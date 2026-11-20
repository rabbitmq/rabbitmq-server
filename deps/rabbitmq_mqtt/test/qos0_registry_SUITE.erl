%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(qos0_registry_SUITE).
-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("amqp10_common/include/amqp10_framing.hrl").

-import(util, [connect/4,
               expect_publishes/3,
               await_exit/1]).
-import(rabbit_ct_broker_helpers, [rpc/5]).
-import(rabbit_ct_helpers, [await_condition/1,
                            await_condition/2]).

-define(TIMEOUT, 30_000).
-define(RC_NO_MATCHING_SUBSCRIBERS, 16#10).
-define(RC_NOT_AUTHORIZED, 16#87).
-define(FF, 'rabbitmq_5.0.0').

all() ->
    [{group, unit},
     {group, cluster_size_3},
     {group, cluster_size_1},
     {group, isolated},
     {group, feature_flag},
     {group, event_exchange}].

groups() ->
    [{unit, [], [route,
                 relay_pool_size,
                 relay_fair_dropping,
                 relay_expensive_publisher,
                 relay_new_publishers,
                 relay_hard_limit_fair]},
     {cluster_size_3, [], cluster_tests()},
     {cluster_size_1, [], single_node_tests()},
     {isolated, [], isolated_tests()},
     {feature_flag, [], [enable_feature_flag]},
     {event_exchange, [], [event_exchange]}].

single_node_tests() ->
    [routing_from_all_protocols,
     overlapping_filters,
     no_local,
     unsubscribe,
     change_qos,
     resumed_session,
     failed_qos_change,
     mandatory_confirms_and_reason_codes,
     match_all,
     relay_hard_limit,
     relay_limits_disabled,
     relay_idle,
     cleanup_many_filters,
     wildcard_word_in_topic,
     large_overlapping_filters,
     metrics,
     discover_from_other_cluster,
     vhost_isolation,
     relay_crash_keeps_registry].

cluster_tests() ->
    single_node_tests() ++
    [retained_messages,
     exchange_to_exchange,
     dead_letter_into_mqtt_exchange,
     dead_letter_retry_into_mqtt_exchange,
     will_message,
     client_id_takeover,
     publisher_order,
     full_sync,
     await_peers_timeout,
     rediscovery_stops_earlier_sync,
     announce_from_peer_that_dropped_it,
     full_state_from_synced_peer,
     full_state_for_dropped_entry,
     qos0_registry_switch].

isolated_tests() ->
    [node_down,
     partition,
     registry_restart_closes_connections,
     sync_replaces_peer_state,
     unsynced_peer_alternate_exchange,
     await_peers_rejoin_and_leave,
     cluster_id_change,
     registry_not_running,
     plugin_disable_enable].

suite() ->
    [{timetrap, {minutes, 10}}].

%% -------------------------------------------------------------------
%% Setup and teardown
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "the QoS 0 registry needs feature flag rabbitmq_5.0.0"};
        false ->
            rabbit_ct_helpers:log_environment(),
            {ok, _} = application:ensure_all_started(amqp10_client),
            rabbit_ct_helpers:run_setup_steps(Config)
    end.

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(Group, Config)
  when Group =:= unit orelse Group =:= isolated ->
    Config;
init_per_group(feature_flag, Config) ->
    start_cluster(feature_flag, 2,
                  [{rabbit, [{forced_feature_flags_on_init, {rel, [], [?FF]}}]}],
                  Config);
init_per_group(event_exchange, Config0) ->
    Config = start_cluster(event_exchange, 1,
                           [{rabbitmq_mqtt, [{exchange, <<"amq.rabbitmq.event">>}]}],
                           Config0),
    ok = rabbit_ct_broker_helpers:enable_plugin(Config, 0, rabbitmq_event_exchange),
    Config;
init_per_group(cluster_size_3 = Group, Config) ->
    start_cluster(Group, 3, [], Config);
init_per_group(cluster_size_1 = Group, Config) ->
    start_cluster(Group, 1, [], Config).

end_per_group(Group, Config)
  when Group =:= unit orelse Group =:= isolated ->
    Config;
end_per_group(_, Config) ->
    stop_cluster(Config).

init_per_testcase(Testcase, Config0) ->
    Config = case lists:member(Testcase, isolated_tests()) of
                 true ->
                     Config1 = case Testcase of
                                   partition ->
                                       rabbit_ct_broker_helpers:configure_dist_proxy(Config0);
                                   _ ->
                                       Config0
                               end,
                     start_cluster(Testcase, 3, [], Config1);
                 false ->
                     Config0
             end,
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    Config1 = case lists:member(Testcase, isolated_tests()) of
                  true -> stop_cluster(Config);
                  false -> Config
              end,
    rabbit_ct_helpers:testcase_finished(Config1, Testcase).

start_cluster(Suffix, Size, AppEnv, Config0) ->
    Config1 = rabbit_ct_helpers:set_config(
                Config0, [{rmq_nodename_suffix, Suffix},
                          {rmq_nodes_count, Size},
                          {rmq_nodes_clustered, true}]),
    Config2 = lists:foldl(fun(Env, C) -> rabbit_ct_helpers:merge_app_env(C, Env) end,
                          Config1, AppEnv),
    rabbit_ct_helpers:run_steps(
      Config2,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

stop_cluster(Config) ->
    rabbit_ct_helpers:run_steps(
      Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

%% -------------------------------------------------------------------
%% Test cases
%% -------------------------------------------------------------------

%% Runs in the Common Test node with the tables of the registry.
relay_pool_size(_Config) ->
    ok = application:set_env(rabbitmq_mqtt, qos0_relay_pool_size, 5000),
    ?assertEqual(1024, rabbit_mqtt_qos0_relay:pool_size()),
    ok = application:set_env(rabbitmq_mqtt, qos0_relay_pool_size, 3),
    ?assertEqual(3, rabbit_mqtt_qos0_relay:pool_size()),
    ok = application:unset_env(rabbitmq_mqtt, qos0_relay_pool_size).

route(_Config) ->
    XName = rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>),
    XSrc = {<<"/">>, <<"amq.topic">>},
    [ets:new(T, [named_table, public, Type])
     || {T, Type} <- [{rabbit_mqtt_qos0_exact, ordered_set},
                      {rabbit_mqtt_qos0_trie, set},
                      {rabbit_mqtt_qos0_trie_bindings, ordered_set},
                      {rabbit_mqtt_qos0_wildcards, set},
                      {rabbit_mqtt_qos0_peers, set},
                      {rabbit_mqtt_qos0_remote_exact, bag},
                      {rabbit_mqtt_qos0_remote_trie, set},
                      {rabbit_mqtt_qos0_remote_trie_bindings, ordered_set},
                      {rabbit_mqtt_qos0_remote_wildcards, set}]],
    %% 3 is the ID of an earlier sync of n2.
    true = ets:insert(rabbit_mqtt_qos0_remote_exact, [{{XSrc, <<"a.b">>}, 1},
                                                      {{XSrc, <<"x.z">>}, 3}]),
    [true = rabbit_topic_trie:insert(rabbit_mqtt_qos0_remote_trie,
                                     rabbit_mqtt_qos0_remote_trie_bindings,
                                     XSrc, BKey, Id)
     || {BKey, Id} <- [{<<"a.*">>, 2}, {<<"x.*">>, 3}]],
    true = ets:insert(rabbit_mqtt_qos0_remote_wildcards, {XSrc, 2}),
    true = ets:insert(rabbit_mqtt_qos0_peers, {peers, [{n1, 1, 4, done},
                                                       {n2, 2, 8, done}]}),
    ?assertEqual({false, [{n1, 4}, {n2, 8}]}, route_data(XName, [<<"a.b">>])),
    ?assertEqual([], rabbit_mqtt_qos0_registry:route(XName, [<<"x.y">>])),
    ?assertEqual([], rabbit_mqtt_qos0_registry:route(XName, [<<"x.z">>])),
    ?assertEqual({false, [{n2, 8}]}, route_data(XName, [<<"x.y">>, <<"a.c">>])),
    true = ets:delete(rabbit_mqtt_qos0_remote_wildcards, XSrc),
    ?assertEqual([], rabbit_mqtt_qos0_registry:route(XName, [<<"a.c">>])),
    true = ets:insert(rabbit_mqtt_qos0_remote_wildcards, {XSrc, 2}),

    true = ets:insert(rabbit_mqtt_qos0_peers, {peers, [{n2, 2, 8, done}]}),
    ?assertEqual({false, [{n2, 8}]}, route_data(XName, [<<"a.b">>])),

    true = ets:insert(rabbit_mqtt_qos0_peers, {peers, [{n1, 1, 4, waiting},
                                                       {n2, 2, 8, started}]}),
    ?assertEqual([], rabbit_mqtt_qos0_registry:route(XName, [<<"other">>])),
    ?assertEqual({false, [{n1, 4}, {n2, 8}]}, route_data(XName, [<<"a.b">>])),

    true = ets:insert(rabbit_mqtt_qos0_peers, {peers, []}),
    ?assertEqual([], rabbit_mqtt_qos0_registry:route(XName, [<<"l.1">>])),
    true = ets:insert(rabbit_mqtt_qos0_exact, {{XSrc, <<"l.1">>, self()}}),
    ?assertEqual({true, []}, route_data(XName, [<<"l.1">>])),
    true = rabbit_topic_trie:insert(rabbit_mqtt_qos0_trie, rabbit_mqtt_qos0_trie_bindings,
                                    XSrc, <<"w.#">>, self()),
    ?assertEqual([], rabbit_mqtt_qos0_registry:route(XName, [<<"w.1">>])),
    true = ets:insert(rabbit_mqtt_qos0_wildcards, {XSrc, 1}),
    ?assertEqual({true, []}, route_data(XName, [<<"w.1">>])),
    ?assertEqual([], rabbit_mqtt_qos0_registry:route(XName, [<<"other">>])).

route_data(XName, RoutingKeys) ->
    [{#resource{name = <<"amq.rabbitmq.mqtt-qos0">>}, #{target := Target}}] =
        rabbit_mqtt_qos0_registry:route(XName, RoutingKeys),
    {qos0_route, _XSrc, Local, Peers} = amqqueue:get_route_data(Target),
    {Local, Peers}.

routing_from_all_protocols(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, node_index(Config, 0), [{proto_ver, v4}]),
    {ok, _, [0, 0]} = emqtt:subscribe(Sub, [{<<"a/1">>, qos0}, {<<"w/+">>, qos0}]),
    ?assertEqual([], qos0_queues(Config)),
    await_interest(Config, <<"a.1">>),
    await_interest(Config, <<"w.x">>),
    Nodes = lists:seq(0, num_nodes(Config) - 1),

    [begin
         Pub = connect(<<"pub", (integer_to_binary(N))/binary>>, Config, N, []),
         ok = emqtt:publish(Pub, <<"a/1">>, <<"mqtt">>, qos0),
         {ok, _} = emqtt:publish(Pub, <<"w/x">>, <<"mqtt qos1">>, qos1),
         ok = expect_publishes(Sub, <<"a/1">>, [<<"mqtt">>]),
         ok = expect_publishes(Sub, <<"w/x">>, [<<"mqtt qos1">>]),
         ok = emqtt:disconnect(Pub),

         Ch = rabbit_ct_client_helpers:open_channel(Config, N),
         amqp_channel:call(Ch, #'basic.publish'{exchange = <<"amq.topic">>,
                                                routing_key = <<"w.y">>},
                           #amqp_msg{payload = <<"amqp091">>}),
         ok = expect_publishes(Sub, <<"w/y">>, [<<"amqp091">>]),
         ok = rabbit_ct_client_helpers:close_channel(Ch),

         ok = amqp10_publish(Config, N, <<"a.1">>, <<"amqp10">>),
         ok = expect_publishes(Sub, <<"a/1">>, [<<"amqp10">>])
     end || N <- Nodes],
    ok = emqtt:disconnect(Sub),
    await_no_interest(Config, <<"a.1">>),
    await_no_interest(Config, <<"w.x">>).

%% A connection whose subscriptions overlap receives each message once with
%% the identifiers of all matching subscriptions.
overlapping_filters(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, node_index(Config, 0), [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, #{'Subscription-Identifier' => 1}, [{<<"o/+">>, [{qos, 0}]}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, #{'Subscription-Identifier' => 2}, [{<<"o/#">>, [{qos, 0}]}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, #{'Subscription-Identifier' => 3}, [{<<"o/x">>, [{qos, 0}]}]),
    await_interest(Config, <<"o.x">>),
    Pub = connect(<<"pub">>, Config, node_index(Config, 1), [{proto_ver, v5}]),
    ok = emqtt:publish(Pub, <<"o/x">>, <<"m1">>, qos0),
    ?assertEqual([1, 2, 3], receive_subscription_ids(Sub, <<"m1">>)),
    ok = emqtt:publish(Pub, <<"o/y">>, <<"m2">>, qos0),
    ?assertEqual([1, 2], receive_subscription_ids(Sub, <<"m2">>)),

    %% The routing key in `CC' also matches `o/x'.
    Ch = rabbit_ct_client_helpers:open_channel(Config, node_index(Config, 2)),
    amqp_channel:call(Ch, #'basic.publish'{exchange = <<"amq.topic">>,
                                           routing_key = <<"o.y">>},
                      #amqp_msg{props = #'P_basic'{headers = [{<<"CC">>, array, [{longstr, <<"o.x">>}]}]},
                                payload = <<"m3">>}),
    ?assertEqual([1, 2, 3], receive_subscription_ids(Sub, <<"m3">>)),
    assert_nothing_received(),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(Sub).

no_local(Config) ->
    Node = node_index(Config, 1),
    C1 = connect(<<"c1">>, Config, Node, [{proto_ver, v5}]),
    C2 = connect(<<"c2">>, Config, Node, [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(C1, #{'Subscription-Identifier' => 1},
                                   [{<<"nl/t">>, [{qos, 0}, {nl, true}]}]),
    {ok, _, [0]} = emqtt:subscribe(C2, <<"nl/t">>, qos0),
    ok = emqtt:publish(C1, <<"nl/t">>, <<"m1">>, qos0),
    ok = expect_publishes(C2, <<"nl/t">>, [<<"m1">>]),
    assert_nothing_received(),

    {ok, _, [0]} = emqtt:subscribe(C1, #{'Subscription-Identifier' => 2},
                                   [{<<"nl/+">>, [{qos, 0}]}]),
    ok = emqtt:publish(C1, <<"nl/t">>, <<"m2">>, qos0),
    ok = expect_publishes(C2, <<"nl/t">>, [<<"m2">>]),
    ?assertEqual([2], receive_subscription_ids(C1, <<"m2">>)),
    assert_nothing_received(),

    {ok, _, [0]} = emqtt:subscribe(C1, #{'Subscription-Identifier' => 1},
                                   [{<<"nl/t">>, [{qos, 0}]}]),
    ok = emqtt:publish(C1, <<"nl/t">>, <<"m3">>, qos0),
    ok = expect_publishes(C2, <<"nl/t">>, [<<"m3">>]),
    ?assertEqual([1, 2], receive_subscription_ids(C1, <<"m3">>)),
    assert_nothing_received(),

    {ok, _, [0]} = emqtt:subscribe(C1, [{<<"nl/t">>, [{qos, 0}, {nl, true}]}]),
    {ok, _, _} = emqtt:unsubscribe(C1, <<"nl/+">>),
    ok = emqtt:publish(C1, <<"nl/t">>, <<"m4">>, qos0),
    ok = expect_publishes(C2, <<"nl/t">>, [<<"m4">>]),
    assert_nothing_received(),
    ok = emqtt:disconnect(C1),
    ok = emqtt:disconnect(C2).

unsubscribe(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, node_index(Config, 2), []),
    {ok, _, [0, 0]} = emqtt:subscribe(Sub, [{<<"u/1">>, qos0}, {<<"u/+/x">>, qos0}]),
    await_interest(Config, <<"u.1">>),
    await_interest(Config, <<"u.2.x">>),
    {ok, _, _} = emqtt:unsubscribe(Sub, [<<"u/1">>, <<"u/+/x">>]),
    await_no_interest(Config, <<"u.1">>),
    await_no_interest(Config, <<"u.2.x">>),
    Pub = connect(<<"pub">>, Config, node_index(Config, 0), [{proto_ver, v5}]),
    {ok, #{reason_code := ?RC_NO_MATCHING_SUBSCRIBERS}} =
        emqtt:publish(Pub, <<"u/1">>, <<"m">>, qos1),
    assert_nothing_received(),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(Sub).

%% A subscription that changes between QoS 0 and QoS 1 moves between the
%% registry and the session's queue.
change_qos(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Sub = connect(ClientId, Config, node_index(Config, 0), [{proto_ver, v5}]),
    Pub = connect(<<"pub">>, Config, node_index(Config, 1), []),
    Topic = <<"q/1">>,
    {ok, _, [0]} = emqtt:subscribe(Sub, Topic, qos0),
    await_interest(Config, <<"q.1">>),
    ok = emqtt:publish(Pub, Topic, <<"m1">>, qos0),
    ok = expect_publishes(Sub, Topic, [<<"m1">>]),

    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, qos1),
    await_no_interest(Config, <<"q.1">>),
    {ok, _} = emqtt:publish(Pub, Topic, <<"m2">>, qos1),
    ok = expect_publishes(Sub, Topic, [<<"m2">>]),

    {ok, _, [0]} = emqtt:subscribe(Sub, Topic, qos0),
    await_interest(Config, <<"q.1">>),
    ok = emqtt:publish(Pub, Topic, <<"m3">>, qos0),
    ok = expect_publishes(Sub, Topic, [<<"m3">>]),
    assert_nothing_received(),
    ?assertEqual([], [B || B <- rpc(Config, 0, rabbit_binding, list, [<<"/">>]),
                           B#binding.key =:= <<"q.1">>]),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(Sub).

%% A QoS change that fails because the old subscription can't be removed
%% doesn't leave the new subscription in the registry.
failed_qos_change(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Node = node_index(Config, 0),
    Topic = <<"fq/1">>,
    C1 = connect(ClientId, Config, Node, [{proto_ver, v5},
                                          {clean_start, false},
                                          {properties, #{'Session-Expiry-Interval' => 60}}]),
    {ok, _, [1]} = emqtt:subscribe(C1, Topic, qos1),
    ok = emqtt:disconnect(C1),
    QName = <<"mqtt-subscription-", ClientId/binary, "qos1">>,
    ok = rabbit_ct_broker_helpers:set_permissions(
           Config, Node, <<"guest">>, <<"/">>,
           <<".*">>, <<"^(?!", QName/binary, "$)">>, <<".*">>),
    ok = rpc(Config, Node, application, set_env,
             [rabbitmq_mqtt, disconnect_on_unauthorized, false]),
    C2 = connect(ClientId, Config, Node, [{proto_ver, v5}, {clean_start, false}]),
    {ok, _, [?RC_NOT_AUTHORIZED]} = emqtt:subscribe(C2, Topic, qos0),
    ?assertEqual(0, maps:get(subscriptions, registry_info(Config, Node))),
    Pub = connect(<<"pub">>, Config, Node, []),
    ok = emqtt:publish(Pub, Topic, <<"m1">>, qos0),
    ok = expect_publishes(C2, Topic, [<<"m1">>]),
    assert_nothing_received(),
    ok = rpc(Config, Node, application, set_env,
             [rabbitmq_mqtt, disconnect_on_unauthorized, true]),
    ok = rabbit_ct_broker_helpers:set_permissions(
           Config, Node, <<"guest">>, <<"/">>, <<".*">>, <<".*">>, <<".*">>),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(C2),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Node),
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = QName}),
    ok = rabbit_ct_client_helpers:close_channel(Ch).

%% A resumed session whose QoS 0 subscriptions are stored as bindings keeps them.
resumed_session(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Node = node_index(Config, 0),
    C1 = connect(ClientId, Config, Node, [{proto_ver, v5},
                                          {clean_start, false},
                                          {properties, #{'Session-Expiry-Interval' => 60}}]),
    {ok, _, [0]} = emqtt:subscribe(C1, <<"rs/1">>, qos0),
    ok = emqtt:disconnect(C1),
    C2 = connect(ClientId, Config, Node, [{proto_ver, v5}, {clean_start, false}]),
    {ok, _, [0]} = emqtt:subscribe(C2, <<"rs/2">>, qos0),
    ?assertEqual(0, maps:get(subscriptions, registry_info(Config, Node))),
    PubNode = node_index(Config, 1),
    ok = rabbit_ct_broker_helpers:await_metadata_store_consistent(Config, PubNode),
    Pub = connect(<<"pub">>, Config, PubNode, []),
    ok = emqtt:publish(Pub, <<"rs/1">>, <<"m1">>, qos0),
    ok = emqtt:publish(Pub, <<"rs/2">>, <<"m2">>, qos0),
    ok = expect_publishes(C2, <<"rs/1">>, [<<"m1">>]),
    ok = expect_publishes(C2, <<"rs/2">>, [<<"m2">>]),
    {ok, _, [0]} = emqtt:unsubscribe(C2, <<"rs/1">>),
    ok = rabbit_ct_broker_helpers:await_metadata_store_consistent(Config, PubNode),
    ok = emqtt:publish(Pub, <<"rs/1">>, <<"m3">>, qos0),
    assert_nothing_received(),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(C2),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Node),
    #'queue.delete_ok'{} = amqp_channel:call(
                             Ch, #'queue.delete'{queue = <<"mqtt-subscription-", ClientId/binary, "qos0">>}),
    ok = rabbit_ct_client_helpers:close_channel(Ch).

mandatory_confirms_and_reason_codes(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, node_index(Config, 0), []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"m/1">>, qos0),
    await_interest(Config, <<"m.1">>),

    Ch = rabbit_ct_client_helpers:open_channel(Config, node_index(Config, 1)),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    amqp_channel:register_return_handler(Ch, self()),
    [amqp_channel:call(Ch, #'basic.publish'{exchange = <<"amq.topic">>,
                                            routing_key = RK,
                                            mandatory = true},
                       #amqp_msg{payload = RK})
     || RK <- [<<"m.1">>, <<"m.none">>]],
    true = amqp_channel:wait_for_confirms(Ch, 30),
    ok = expect_publishes(Sub, <<"m/1">>, [<<"m.1">>]),
    receive {#'basic.return'{routing_key = <<"m.none">>}, _} -> ok
    after ?TIMEOUT -> ct:fail(missing_basic_return)
    end,
    assert_nothing_received(),
    ok = rabbit_ct_client_helpers:close_channel(Ch),

    Pub = connect(<<"pub">>, Config, node_index(Config, 2), [{proto_ver, v5}]),
    {ok, #{reason_code := 0}} = emqtt:publish(Pub, <<"m/1">>, <<"p1">>, qos1),
    {ok, #{reason_code := ?RC_NO_MATCHING_SUBSCRIBERS}} =
        emqtt:publish(Pub, <<"m/none">>, <<"p2">>, qos1),
    ok = expect_publishes(Sub, <<"m/1">>, [<<"p1">>]),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(Sub).

match_all(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, node_index(Config, 0), [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, #{'Subscription-Identifier' => 1}, [{<<"#">>, [{qos, 0}]}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, #{'Subscription-Identifier' => 2}, [{<<"+">>, [{qos, 0}]}]),
    await_interest(Config, <<"any">>),
    Pub = connect(<<"pub">>, Config, node_index(Config, 1), []),
    ok = emqtt:publish(Pub, <<"any">>, <<"m1">>, qos0),
    ?assertEqual([1, 2], receive_subscription_ids(Sub, <<"m1">>)),
    ok = emqtt:publish(Pub, <<"any/level">>, <<"m2">>, qos0),
    ?assertEqual([1], receive_subscription_ids(Sub, <<"m2">>)),
    assert_nothing_received(),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(Sub).

%% Retained messages are stored on each node.
retained_messages(Config) ->
    Pub0 = connect(<<"pub0">>, Config, 0, [{proto_ver, v5}]),
    {ok, _} = emqtt:publish(Pub0, <<"r/1">>, #{}, <<"retained">>, [{qos, 1}, {retain, true}]),
    ok = emqtt:disconnect(Pub0),
    Pub = connect(<<"pub">>, Config, 1, [{proto_ver, v5}]),
    Sub1 = connect(<<"sub1">>, Config, 0, [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(Sub1, <<"r/1">>, [{qos, 0}, {rap, true}]),
    receive {publish, #{client_pid := Sub1, payload := <<"retained">>, retain := true}} -> ok
    after ?TIMEOUT -> ct:fail(missing_retained_message)
    end,
    await_interest(Config, <<"r.1">>),
    {ok, _} = emqtt:publish(Pub, <<"r/1">>, #{}, <<"live">>, [{qos, 1}, {retain, true}]),
    receive {publish, #{client_pid := Sub1, payload := <<"live">>, retain := true}} -> ok
    after ?TIMEOUT -> ct:fail(missing_message)
    end,
    {ok, _} = emqtt:publish(Pub, <<"r/1">>, #{}, <<>>, [{qos, 1}, {retain, true}]),
    receive {publish, #{client_pid := Sub1, payload := <<>>}} -> ok
    after ?TIMEOUT -> ct:fail(missing_message)
    end,
    ok = emqtt:disconnect(Sub1),
    ok = emqtt:disconnect(Pub).

%% The MQTT exchange is the destination and the source of exchange bindings
%% that form a cycle.
exchange_to_exchange(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"e2e/#">>, qos0),
    await_interest(Config, <<"e2e.1">>),
    {Connection, Session} = amqp10_open(Config, 1),
    {ok, LinkPair} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session, <<"pair">>),
    X = <<"e2e-fanout">>,
    QName = <<"e2e-queue">>,
    ok = rabbitmq_amqp_client:declare_exchange(LinkPair, X, #{type => <<"fanout">>}),
    ok = rabbitmq_amqp_client:bind_exchange(LinkPair, <<"amq.topic">>, X, <<>>, #{}),
    ok = rabbitmq_amqp_client:bind_exchange(LinkPair, X, <<"amq.topic">>, <<"e2e.#">>, #{}),
    {ok, _} = rabbitmq_amqp_client:declare_queue(LinkPair, QName, #{}),
    ok = rabbitmq_amqp_client:bind_queue(LinkPair, QName, X, <<>>, #{}),

    ok = amqp10_publish(Config, 1, X, <<"e2e.1">>, <<"to fanout">>),
    ok = expect_publishes(Sub, <<"e2e/1">>, [<<"to fanout">>]),
    Pub = connect(<<"pub">>, Config, 1, []),
    ok = emqtt:publish(Pub, <<"e2e/2">>, <<"to amq.topic">>, qos0),
    ok = expect_publishes(Sub, <<"e2e/2">>, [<<"to amq.topic">>]),
    assert_nothing_received(),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, rabbitmq_amqp_address:queue(QName), settled),
    ?assertEqual([<<"to fanout">>, <<"to amq.topic">>],
                 [begin
                      {ok, Msg} = amqp10_client:get_msg(Receiver),
                      amqp10_msg:body_bin(Msg)
                  end || _ <- [1, 2]]),
    ?assertEqual({error, timeout}, amqp10_client:get_msg(Receiver, 300)),

    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QName),
    ok = rabbitmq_amqp_client:delete_exchange(LinkPair, X),
    ok = rabbitmq_amqp_client:detach_management_link_pair_sync(LinkPair),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    [ok = emqtt:disconnect(C) || C <- [Sub, Pub]].

%% Dead lettering at most once and at least once routes to the subscription.
dead_letter_into_mqtt_exchange(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"dl/+">>, qos0),
    await_interest(Config, <<"dl.x">>),
    Ch = rabbit_ct_client_helpers:open_channel(Config, 1),
    lists:foreach(
      fun({Q, Args}) ->
              #'queue.declare_ok'{} =
                  amqp_channel:call(Ch, #'queue.declare'{
                                           queue = Q,
                                           durable = true,
                                           arguments = [{<<"x-dead-letter-exchange">>, longstr, <<"amq.topic">>},
                                                        {<<"x-dead-letter-routing-key">>, longstr, <<"dl.", Q/binary>>},
                                                        {<<"x-message-ttl">>, long, 0} | Args]}),
              amqp_channel:call(Ch, #'basic.publish'{routing_key = Q},
                                #amqp_msg{payload = Q}),
              ok = expect_publishes(Sub, <<"dl/", Q/binary>>, [Q]),
              #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = Q})
      end, [{<<"classic">>, []},
            {<<"quorum">>, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                            {<<"x-dead-letter-strategy">>, longstr, <<"at-least-once">>},
                            {<<"x-overflow">>, longstr, <<"reject-publish">>}]}]),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    ok = emqtt:disconnect(Sub).

%% A message dead lettered with at-least-once dead lettering before the
%% subscription exists is delivered when the dead letter worker retries.
dead_letter_retry_into_mqtt_exchange(Config) ->
    Nodes = lists:seq(0, num_nodes(Config) - 1),
    Key = dead_letter_worker_publisher_confirm_timeout,
    {ok, Timeout} = rpc(Config, 0, application, get_env, [rabbit, Key]),
    [ok = rpc(Config, N, application, set_env, [rabbit, Key, 1000]) || N <- Nodes],
    try
        Q = <<"dl-retry">>,
        Ch = rabbit_ct_client_helpers:open_channel(Config, 1),
        #'queue.declare_ok'{} =
            amqp_channel:call(Ch, #'queue.declare'{
                                     queue = Q,
                                     durable = true,
                                     arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                                  {<<"x-dead-letter-exchange">>, longstr, <<"amq.topic">>},
                                                  {<<"x-dead-letter-routing-key">>, longstr, <<"dl.retry">>},
                                                  {<<"x-dead-letter-strategy">>, longstr, <<"at-least-once">>},
                                                  {<<"x-overflow">>, longstr, <<"reject-publish">>},
                                                  {<<"x-message-ttl">>, long, 0}]}),
        amqp_channel:call(Ch, #'basic.publish'{routing_key = Q}, #amqp_msg{payload = Q}),
        Server = {binary_to_atom(<<"%2F_", Q/binary>>), node_name(Config, 1)},
        DeadLettered = fun() ->
                               {ok, {_, {N, _Bytes}}, _} =
                                   rpc(Config, 1, ra, local_query,
                                       [Server, fun rabbit_fifo:query_stat_dlx/1]),
                               N
                       end,
        await_condition(fun() -> DeadLettered() =:= 1 end),

        Sub = connect(?FUNCTION_NAME, Config, 0, []),
        {ok, _, [0]} = emqtt:subscribe(Sub, <<"dl/retry">>, qos0),
        ok = expect_publishes(Sub, <<"dl/retry">>, [Q]),
        await_condition(fun() -> DeadLettered() =:= 0 end),
        #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = Q}),
        ok = rabbit_ct_client_helpers:close_channel(Ch),
        ok = emqtt:disconnect(Sub)
    after
        [ok = rpc(Config, N, application, set_env, [rabbit, Key, Timeout]) || N <- Nodes]
    end.

will_message(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"will/t">>, qos0),
    await_interest(Config, <<"will.t">>),
    C = connect(<<"will-client">>, Config, 1, [{will_topic, <<"will/t">>},
                                               {will_payload, <<"gone">>},
                                               {will_qos, 0}]),
    unlink(C),
    exit(C, kill),
    ok = expect_publishes(Sub, <<"will/t">>, [<<"gone">>]),
    ok = emqtt:disconnect(Sub).

client_id_takeover(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    process_flag(trap_exit, true),
    C1 = connect(ClientId, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(C1, <<"takeover/t">>, qos0),
    C2 = connect(ClientId, Config, 1, []),
    await_exit(C1),
    {ok, _, [0]} = emqtt:subscribe(C2, <<"takeover/t">>, qos0),
    await_condition(fun() -> maps:get(subscriptions, registry_info(Config, 0)) =:= 0 end),
    await_condition(fun() -> route(Config, 0, <<"takeover.t">>) =:= [node_name(Config, 1)] end),
    Pub = connect(<<"pub">>, Config, 2, []),
    ok = emqtt:publish(Pub, <<"takeover/t">>, <<"m">>, qos0),
    ok = expect_publishes(C2, <<"takeover/t">>, [<<"m">>]),
    assert_nothing_received(),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(C2).

%% Each subscriber receives each publisher's messages in order. QoS 0
%% messages can be dropped, but not reordered.
publisher_order(Config) ->
    N = 2000,
    Subs = [begin
                S = connect(<<"sub", (integer_to_binary(I))/binary>>, Config, I, []),
                {ok, _, [0]} = emqtt:subscribe(S, <<"ord/#">>, qos0),
                S
            end || I <- [0, 1, 2]],
    await_condition(fun() -> length(route(Config, 0, <<"ord.x">>)) =:= 3 andalso
                             length(route(Config, 1, <<"ord.x">>)) =:= 3 andalso
                             length(route(Config, 2, <<"ord.x">>)) =:= 3
                    end),
    Pubs = [connect(<<"pub", (integer_to_binary(I))/binary>>, Config, I, []) || I <- [0, 1, 2]],
    Self = self(),
    [spawn_link(fun() ->
                        [ok = emqtt:publish(P, <<"ord/", (integer_to_binary(I))/binary>>,
                                            integer_to_binary(Seq), qos0)
                         || Seq <- lists:seq(1, N)],
                        Self ! {published, I}
                end) || {I, P} <- lists:enumerate(Pubs)],
    [receive {published, I} -> ok after ?TIMEOUT -> ct:fail(publish_timeout) end
     || I <- [1, 2, 3]],
    Received = collect_publishes(#{}),
    lists:foreach(
      fun(S) ->
              lists:foreach(
                fun(I) ->
                        Seqs = lists:reverse(
                                 maps:get({S, <<"ord/", (integer_to_binary(I))/binary>>},
                                          Received)),
                        ct:pal("Subscriber ~p received ~b messages from publisher ~b",
                               [S, length(Seqs), I]),
                        ?assertEqual(lists:usort(Seqs), Seqs),
                        ?assertEqual(N, lists:last(Seqs))
                end, [1, 2, 3])
      end, Subs),
    [ok = emqtt:disconnect(C) || C <- Subs ++ Pubs].

%% A registry that starts receives the full state of its peers in chunks
%% before its start returns.
full_sync(Config) ->
    N = 12_000,
    Filters = [<<"sync.", (integer_to_binary(I))/binary>> || I <- lists:seq(1, N)] ++
              [<<"sync.*.", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 100)],
    Subscriber = spawn_subscriber(Config, 0, Filters),
    await_condition(fun() -> peer_info(Config, 1, 0) =:= #{exact_filters => N,
                                                         wildcard_filters => 100,
                                                         synced => true} end),
    ok = rpc(Config, 1, rabbit_mqtt_qos0_sup, stop, []),
    ok = rpc(Config, 1, rabbit_mqtt_qos0_sup, start, []),
    ?assertEqual(#{exact_filters => N,
                   wildcard_filters => 100,
                   synced => true}, peer_info(Config, 1, 0)),
    ?assertMatch(#{synced := true}, peer_info(Config, 1, 2)),
    ?assertEqual([node_name(Config, 0)], route(Config, 1, <<"sync.123">>)),
    ?assertEqual([node_name(Config, 0)], route(Config, 1, <<"sync.x.99">>)),
    ?assertEqual([], route(Config, 1, <<"sync.x.101">>)),
    Subscriber ! stop.

%% A registry that starts while another registry doesn't respond waits for it
%% for at most 15 seconds.
await_peers_timeout(Config) ->
    Registry = rpc(Config, 1, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    ok = rpc(Config, 0, rabbit_mqtt_qos0_sup, stop, []),
    ok = rpc(Config, 1, sys, suspend, [Registry]),
    {Time, ok} = timer:tc(fun() -> rpc(Config, 0, rabbit_mqtt_qos0_sup, start, []) end,
                          millisecond),
    ok = rpc(Config, 1, sys, resume, [Registry]),
    ?assert(Time >= 15_000),
    await_condition(fun() -> peer_info(Config, 0, 1) =/= undefined andalso
                             peer_info(Config, 1, 0) =/= undefined end).

%% Node 1 drops node 0 and discovers it again twice from announces of node 0.
%% Node 1 requests the full state of node 0 twice, and node 0 sends it once.
rediscovery_stops_earlier_sync(Config) ->
    N = 20_000,
    Subscriber = spawn_subscriber(Config, 0, [<<"rs.", (integer_to_binary(I))/binary>>
                                              || I <- lists:seq(1, N)]),
    Synced = #{exact_filters => N, wildcard_filters => 0, synced => true},
    await_condition(fun() -> peer_info(Config, 1, 0) =:= Synced end),
    Registry0 = rpc(Config, 0, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    Registry1 = rpc(Config, 1, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    Tracer = rpc(Config, 1, ?MODULE, start_sync_tracer, [self(), Registry1]),
    Down = {'DOWN', make_ref(), process, Registry0, noconnection},
    ok = rpc(Config, 1, sys, suspend, [Registry1]),
    [begin
         Down = rpc(Config, 1, erlang, send, [Registry1, Down]),
         Registry0 ! {nodeup, node_name(Config, 1)},
         await_condition(fun() -> rpc(Config, 1, ?MODULE, count_discovers,
                                      [Registry1, Registry0]) =:= I end)
     end || I <- [1, 2]],
    ok = rpc(Config, 0, sys, suspend, [Registry0]),
    ok = rpc(Config, 1, sys, resume, [Registry1]),
    await_condition(fun() -> rpc(Config, 0, ?MODULE, count_discovers,
                                 [Registry0, Registry1]) =:= 2 end),
    ok = rpc(Config, 0, sys, resume, [Registry0]),
    receive last_sync_chunk -> ok
    after ?TIMEOUT -> ct:fail(missing_sync)
    end,
    receive last_sync_chunk -> ct:fail(second_sync)
    after 2000 -> ok
    end,
    await_condition(fun() -> peer_info(Config, 1, 0) =:= Synced end),
    ?assertMatch(#{synced := true}, peer_info(Config, 0, 1)),
    ?assertEqual([node_name(Config, 0)], route(Config, 1, <<"rs.1">>)),
    ?assertEqual([], route(Config, 1, <<"rs.0">>)),
    _ = rpc(Config, 1, erlang, trace, [Registry1, false, ['receive']]),
    Tracer ! stop,
    Subscriber ! stop.

%% Node 1 drops node 0 and announces itself. Node 0 still knows node 1, and
%% answers, so that node 1 discovers node 0 again and gets its full state.
announce_from_peer_that_dropped_it(Config) ->
    Subscriber = spawn_subscriber(Config, 0, [<<"ad.1">>]),
    Synced = #{exact_filters => 1, wildcard_filters => 0, synced => true},
    await_condition(fun() -> peer_info(Config, 1, 0) =:= Synced end),
    Registry0 = rpc(Config, 0, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    Down = {'DOWN', make_ref(), process, Registry0, noconnection},
    Down = rpc(Config, 1, erlang, send, [rabbit_mqtt_qos0_registry, Down]),
    await_condition(fun() -> peer_info(Config, 1, 0) =:= undefined end),
    Nodeup = {nodeup, node_name(Config, 0)},
    Nodeup = rpc(Config, 1, erlang, send, [rabbit_mqtt_qos0_registry, Nodeup]),
    await_condition(fun() -> peer_info(Config, 1, 0) =:= Synced end),
    ?assertEqual([node_name(Config, 0)], route(Config, 1, <<"ad.1">>)),
    ?assertEqual([], route(Config, 1, <<"ad.2">>)),
    Subscriber ! stop.

%% A registry ignores a full state from a peer whose full state it already has,
%% for example after it requested it twice, and keeps routing to the filters
%% of the peer.
full_state_from_synced_peer(Config) ->
    Subscriber = spawn_subscriber(Config, 0, [<<"fs.1">>]),
    Synced = #{exact_filters => 1, wildcard_filters => 0, synced => true},
    await_condition(fun() -> peer_info(Config, 1, 0) =:= Synced end),
    Registry0 = rpc(Config, 0, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    N0 = node_name(Config, 0),
    Down = {'DOWN', make_ref(), process, Registry0, noconnection},
    Ref = rpc(Config, 1, ?MODULE, request_ref, [[Down, {nodeup, N0}], N0]),
    await_condition(fun() -> peer_info(Config, 1, 0) =:= Synced end),
    Msg = {sync_start, Registry0, Ref},
    Msg = rpc(Config, 1, erlang, send, [rabbit_mqtt_qos0_registry, Msg]),
    ?assertEqual(Synced, peer_info(Config, 1, 0)),
    ?assertEqual([N0], route(Config, 1, <<"fs.1">>)),
    Subscriber ! stop.

%% Node 1 is behind on its mailbox while its connection to node 0 drops twice.
%% In between, node 0 sends its full state for a request of the entry that
%% node 1 then drops. Node 1 ignores it, and gets the full state that its new
%% entry requests.
full_state_for_dropped_entry(Config) ->
    Sub1 = spawn_subscriber(Config, 0, [<<"fd.1">>]),
    Synced = #{exact_filters => 1, wildcard_filters => 0, synced => true},
    await_condition(fun() -> peer_info(Config, 1, 0) =:= Synced end),
    Registry0 = rpc(Config, 0, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    Registry1 = rpc(Config, 1, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    N0 = node_name(Config, 0),
    Down0 = {'DOWN', make_ref(), process, Registry0, noconnection},
    Down1 = {'DOWN', make_ref(), process, Registry1, noconnection},
    ok = rpc(Config, 1, sys, suspend, [Registry1]),
    Down0 = rpc(Config, 1, erlang, send, [Registry1, Down0]),
    Registry0 ! Down1,
    await_condition(fun() -> peer_info(Config, 0, 1) =:= undefined end),
    #{cluster_id := ClusterId, relay_pool_size := PoolSize} = registry_info(Config, 0),
    Registry0 ! {discover, Registry1, 1, #{cluster_id => ClusterId,
                                           relay_pool_size => PoolSize,
                                           reply => false,
                                           request_sync => make_ref()}},
    await_condition(fun() -> rpc(Config, 1, ?MODULE, received_full_state,
                                 [Registry1, Registry0]) end),
    Registry0 ! Down1,
    await_condition(fun() -> peer_info(Config, 0, 1) =:= undefined end),
    Sub1 ! stop,
    Sub2 = spawn_subscriber(Config, 0, [<<"fd.2">>]),
    await_condition(fun() -> route(Config, 0, <<"fd.1">>) =:= [] end),
    Registry0 ! {nodeup, node_name(Config, 1)},
    ok = rpc(Config, 1, sys, resume, [Registry1]),
    await_condition(fun() -> route(Config, 1, <<"fd.2">>) =:= [N0] end),
    ?assertEqual([], route(Config, 1, <<"fd.1">>)),
    ?assertEqual(Synced, peer_info(Config, 1, 0)),
    await_condition(fun() -> synced(Config, 0, 1) end),
    Sub2 ! stop.

node_down(Config) ->
    Sub0 = connect(<<"sub">>, Config, 2, []),
    {ok, _, [0]} = emqtt:subscribe(Sub0, <<"nd/1">>, qos0),
    await_interest(Config, <<"nd.1">>),
    process_flag(trap_exit, true),
    ok = rabbit_ct_broker_helpers:stop_node(Config, 2),
    await_exit(Sub0),
    await_condition(fun() -> route(Config, 0, <<"nd.1">>) =:= [] andalso
                             route(Config, 1, <<"nd.1">>) =:= [] end),

    Sub = connect(<<"sub">>, Config, 1, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"nd/1">>, qos0),
    await_condition(fun() -> route(Config, 0, <<"nd.1">>) =:= [node_name(Config, 1)] end),
    Pub0 = connect(<<"pub0">>, Config, 0, []),
    ok = emqtt:publish(Pub0, <<"nd/1">>, <<"m1">>, qos0),
    ok = expect_publishes(Sub, <<"nd/1">>, [<<"m1">>]),

    ok = rabbit_ct_broker_helpers:start_node(Config, 2),
    await_condition(fun() -> route(Config, 2, <<"nd.1">>) =:= [node_name(Config, 1)] end),
    Pub2 = connect(<<"pub2">>, Config, 2, []),
    ok = emqtt:publish(Pub2, <<"nd/1">>, <<"m2">>, qos0),
    ok = expect_publishes(Sub, <<"nd/1">>, [<<"m2">>]),
    [ok = emqtt:disconnect(C) || C <- [Sub, Pub0, Pub2]].

%% The view of interest is not transitive: node 0 and node 1 cannot reach
%% each other, but both reach node 2. Clients connect before the partition,
%% because a CONNECT needs the metadata store.
partition(Config) ->
    [N0, N1, _N2] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Sub0 = connect(<<"sub0">>, Config, 0, []),
    Sub1 = connect(<<"sub1">>, Config, 1, []),
    Pub0 = connect(<<"pub0">>, Config, 0, []),
    Pub2 = connect(<<"pub2">>, Config, 2, []),
    rabbit_ct_broker_helpers:block_traffic_between(N0, N1),
    await_condition(fun() -> not lists:member(N1, rpc(Config, 0, erlang, nodes, [])) end, 60_000),
    {ok, _, [0]} = emqtt:subscribe(Sub0, <<"p/0">>, qos0),
    {ok, _, [0]} = emqtt:subscribe(Sub1, <<"p/1">>, qos0),
    await_condition(fun() -> route(Config, 2, <<"p.0">>) =:= [N0] andalso
                             route(Config, 2, <<"p.1">>) =:= [N1] end),
    ?assertEqual([], route(Config, 0, <<"p.1">>)),
    ok = emqtt:publish(Pub2, <<"p/0">>, <<"m0">>, qos0),
    ok = emqtt:publish(Pub2, <<"p/1">>, <<"m1">>, qos0),
    ok = expect_publishes(Sub0, <<"p/0">>, [<<"m0">>]),
    ok = expect_publishes(Sub1, <<"p/1">>, [<<"m1">>]),

    rabbit_ct_broker_helpers:allow_traffic_between(N0, N1),
    await_condition(fun() -> route(Config, 0, <<"p.1">>) =:= [N1] andalso
                             route(Config, 1, <<"p.0">>) =:= [N0] end, 60_000),
    ok = emqtt:publish(Pub0, <<"p/1">>, <<"m2">>, qos0),
    ok = expect_publishes(Sub1, <<"p/1">>, [<<"m2">>]),
    [ok = emqtt:disconnect(C) || C <- [Sub0, Sub1, Pub0, Pub2]].

%% Connections must not outlive the registry, which holds their subscriptions.
registry_restart_closes_connections(Config) ->
    process_flag(trap_exit, true),
    Sub = connect(<<"sub">>, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"rr/1">>, qos0),
    await_interest(Config, <<"rr.1">>),
    OldPid = rpc(Config, 0, erlang, whereis, [rabbit_mqtt_qos0_registry]),
    true = rpc(Config, 0, erlang, exit, [OldPid, kill]),
    await_exit(Sub),
    await_condition(fun() -> route(Config, 1, <<"rr.1">>) =:= [] end),
    await_condition(fun() ->
                            case rpc(Config, 0, erlang, whereis, [rabbit_mqtt_qos0_registry]) of
                                Pid when is_pid(Pid) -> Pid =/= OldPid;
                                undefined -> false
                            end
                    end),
    Sub2 = connect(<<"sub2">>, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub2, <<"rr/1">>, qos0),
    await_interest(Config, <<"rr.1">>),
    Pub = connect(<<"pub">>, Config, 1, []),
    ok = emqtt:publish(Pub, <<"rr/1">>, <<"m">>, qos0),
    ok = expect_publishes(Sub2, <<"rr/1">>, [<<"m">>]),
    [ok = emqtt:disconnect(C) || C <- [Sub2, Pub]].

%% Publishers on every node reach a connection that subscribes while the registry
%% of its node isn't running, because it uses a QoS 0 queue.
registry_not_running(Config) ->
    ok = rpc(Config, 0, supervisor, terminate_child,
             [rabbit_mqtt_qos0_sup, rabbit_mqtt_qos0_registry]),
    Sub = connect(<<"sub">>, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"nr/1">>, qos0),
    ?assertMatch([_], qos0_queues(Config)),
    Pubs = [connect(<<"pub", (integer_to_binary(N))/binary>>, Config, N, []) || N <- [0, 1]],
    [ok = emqtt:publish(Pub, <<"nr/1">>, <<"m">>, qos0) || Pub <- Pubs],
    ok = expect_publishes(Sub, <<"nr/1">>, [<<"m">>, <<"m">>]),
    {ok, _} = rpc(Config, 0, supervisor, restart_child,
                  [rabbit_mqtt_qos0_sup, rabbit_mqtt_qos0_registry]),
    [ok = emqtt:publish(Pub, <<"nr/1">>, <<"m2">>, qos0) || Pub <- Pubs],
    ok = expect_publishes(Sub, <<"nr/1">>, [<<"m2">>, <<"m2">>]),
    [ok = emqtt:disconnect(C) || C <- [Sub | Pubs]].

plugin_disable_enable(Config) ->
    Sub = connect(<<"sub">>, Config, 1, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"pde/1">>, qos0),
    await_interest(Config, <<"pde.1">>),

    ok = rabbit_ct_broker_helpers:disable_plugin(Config, 0, rabbitmq_mqtt),
    [?assertEqual(undefined, rpc(Config, 0, erlang, whereis, [Name]))
     || Name <- [rabbit_mqtt_qos0_sup, rabbit_mqtt_qos0_relay_sup, rabbit_mqtt_qos0_registry]],
    ?assertEqual(undefined, rpc(Config, 0, persistent_term, get,
                                [rabbit_exchange_type_topic_route_extension, undefined])),
    await_condition(fun() -> peer_info(Config, 1, 0) =:= undefined end),
    Ch = rabbit_ct_client_helpers:open_channel(Config, 0),
    QName = <<"pde">>,
    #'queue.declare_ok'{} = amqp_channel:call(Ch, #'queue.declare'{queue = QName,
                                                                     durable = true}),
    #'queue.bind_ok'{} = amqp_channel:call(Ch, #'queue.bind'{queue = QName,
                                                             exchange = <<"amq.topic">>,
                                                             routing_key = <<"pde.1">>}),
    Publish = fun(Payload) ->
                      amqp_channel:call(Ch, #'basic.publish'{exchange = <<"amq.topic">>,
                                                             routing_key = <<"pde.1">>},
                                        #amqp_msg{payload = Payload})
              end,
    ok = Publish(<<"m1">>),
    await_condition(fun() ->
                            case amqp_channel:call(Ch, #'basic.get'{queue = QName, no_ack = true}) of
                                {#'basic.get_ok'{}, #amqp_msg{payload = <<"m1">>}} -> true;
                                #'basic.get_empty'{} -> false
                            end
                    end),

    ok = rabbit_ct_broker_helpers:enable_plugin(Config, 0, rabbitmq_mqtt),
    ok = Publish(<<"m2">>),
    ok = expect_publishes(Sub, <<"pde/1">>, [<<"m2">>]),
    Sub0 = connect(<<"sub0">>, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub0, <<"pde/2">>, qos0),
    await_interest(Config, <<"pde.2">>),
    Pub = connect(<<"pub">>, Config, 1, []),
    ok = emqtt:publish(Pub, <<"pde/2">>, <<"m3">>, qos0),
    ok = expect_publishes(Sub0, <<"pde/2">>, [<<"m3">>]),

    %% `rabbitmq-plugins enable' starts a stopped plugin, whose registry is
    %% still running.
    unlink(Sub0),
    ok = rpc(Config, 0, application, stop, [rabbitmq_mqtt]),
    ok = rabbit_ct_broker_helpers:enable_plugin(Config, 0, rabbitmq_mqtt),
    Sub0b = connect(<<"sub0">>, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub0b, <<"pde/2">>, qos0),
    await_interest(Config, <<"pde.2">>),
    ok = emqtt:publish(Pub, <<"pde/2">>, <<"m4">>, qos0),
    ok = expect_publishes(Sub0b, <<"pde/2">>, [<<"m4">>]),

    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = QName}),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    [ok = emqtt:disconnect(C) || C <- [Sub, Sub0b, Pub]].

%% A full state replaces what the peer sent before it. Chunks that arrive
%% before `sync_start' belong to a sync that started before the peer was
%% discovered. Until the full state has arrived, the peer gets the messages
%% that match the filters received so far.
sync_replaces_peer_state(Config) ->
    Peer = rpc(Config, 1, erlang, spawn, [timer, sleep, [infinity]]),
    ClusterId = rpc(Config, 0, rabbit_nodes, persistent_cluster_id, []),
    Registry = {rabbit_mqtt_qos0_registry, node_name(Config, 0)},
    XSrc = {<<"/">>, <<"amq.topic">>},
    N1 = node_name(Config, 1),
    Discover = {discover, Peer, 1, #{cluster_id => ClusterId, relay_pool_size => 1,
                                     reply => false, request_sync => false}},
    Ref = rpc(Config, 0, ?MODULE, request_ref, [[Discover], N1]),
    Other = {<<"/">>, <<"other">>},
    Registry ! {update, Peer, [{add, XSrc, <<"stale.1">>}, {add, Other, <<"stale.*">>}]},
    Registry ! {sync, Peer, [{XSrc, <<"old.1">>}], false},
    await_condition(fun() -> peer_info(Config, 0, 1) =:= #{exact_filters => 1,
                                                         wildcard_filters => 1,
                                                         synced => false} end),
    ?assertEqual([N1], route(Config, 0, <<"stale.1">>)),
    ?assertEqual([], route(Config, 0, <<"old.1">>)),
    Registry ! {sync_start, Peer, Ref},
    Registry ! {sync, Peer, [{XSrc, <<"new.1">>}, {XSrc, <<"new.*">>}], true},
    VHostXSrc = {<<"vh">>, <<"amq.topic">>},
    Registry ! {update, Peer, [{add, VHostXSrc, <<"vh.1">>}]},
    await_condition(fun() -> peer_info(Config, 0, 1) =:= #{exact_filters => 2,
                                                         wildcard_filters => 1,
                                                         synced => false} end),
    ?assertEqual([N1], route(Config, 0, <<"new.1">>)),
    ?assertEqual([N1], route(Config, 0, <<"new.x">>)),
    ?assertEqual([N1], route(Config, 0, <<"vh">>, <<"vh.1">>)),
    ?assertEqual([], route(Config, 0, <<"stale.1">>)),
    ?assertEqual([], route(Config, 0, <<"other.1">>)),
    ?assertEqual([], route(Config, 0, <<"vh">>, <<"vh.2">>)),
    ?assertEqual([], route(Config, 0, <<"other-vh">>, <<"new.1">>)),
    Registry ! {sync, Peer, [], false},
    await_condition(fun() -> peer_info(Config, 0, 1) =:= #{exact_filters => 2,
                                                         wildcard_filters => 1,
                                                         synced => true} end),
    await_condition(fun() -> remote_wildcards(Config, 0) =:= [{XSrc, 1}] end),
    ?assertEqual([N1], route(Config, 0, <<"new.1">>)),
    ?assertEqual([N1], route(Config, 0, <<"new.x">>)),
    ?assertEqual([N1], route(Config, 0, <<"vh">>, <<"vh.1">>)),
    ?assertEqual([], route(Config, 0, <<"stale.1">>)),
    ?assertEqual([], route(Config, 0, <<"old.1">>)),
    exit(Peer, kill),
    await_condition(fun() -> remote_wildcards(Config, 0) =:= [] andalso
                             remote_table_sizes(Config, 0) =:= [0, 0, 0] end).

%% A message that matches none of the filters received so far from a peer
%% whose sync is in progress goes to the alternate exchange.
unsynced_peer_alternate_exchange(Config) ->
    Peer = rpc(Config, 1, erlang, spawn, [timer, sleep, [infinity]]),
    ClusterId = rpc(Config, 0, rabbit_nodes, persistent_cluster_id, []),
    Registry = {rabbit_mqtt_qos0_registry, node_name(Config, 0)},
    Discover = {discover, Peer, 1, #{cluster_id => ClusterId, relay_pool_size => 1,
                                     reply => false, request_sync => false}},
    Ref = rpc(Config, 0, ?MODULE, request_ref, [[Discover], node_name(Config, 1)]),
    Registry ! {sync_start, Peer, Ref},
    Registry ! {sync, Peer, [{{<<"/">>, <<"amq.topic">>}, <<"ae.1">>}], true},
    await_condition(fun() -> peer_info(Config, 0, 1) =:= #{exact_filters => 1,
                                                         wildcard_filters => 0,
                                                         synced => false} end),
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"ae">>, <<"^amq\\.topic$">>, <<"exchanges">>,
           [{<<"alternate-exchange">>, <<"amq.fanout">>}]),
    {Connection, Session} = amqp10_open(Config, 0),
    {ok, LinkPair} = rabbitmq_amqp_client:attach_management_link_pair_sync(Session, <<"pair">>),
    QName = <<"ae-queue">>,
    {ok, _} = rabbitmq_amqp_client:declare_queue(LinkPair, QName, #{}),
    ok = rabbitmq_amqp_client:bind_queue(LinkPair, QName, <<"amq.fanout">>, <<>>, #{}),
    ok = amqp10_publish(Config, 0, <<"ae.1">>, <<"m1">>),
    ok = amqp10_publish(Config, 0, <<"ae.2">>, <<"m2">>),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, rabbitmq_amqp_address:queue(QName), settled),
    {ok, Msg} = amqp10_client:get_msg(Receiver),
    ?assertEqual(<<"m2">>, amqp10_msg:body_bin(Msg)),
    ?assertEqual({error, timeout}, amqp10_client:get_msg(Receiver, 300)),
    ok = rabbitmq_amqp_client:detach_management_link_pair_sync(LinkPair),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    exit(Peer, kill).

%% A registry that starts waits for a peer that rejoins after it has sent its
%% full state, and not for a peer that leaves.
await_peers_rejoin_and_leave(Config) ->
    Unsynced = #{exact_filters => 0, wildcard_filters => 0, synced => false},
    await_condition(fun() -> peer_info(Config, 0, 1) =:= Unsynced#{synced := true} end),
    ok = rpc(Config, 2, rabbit_mqtt_qos0_sup, stop, []),
    Info = #{cluster_id => rpc(Config, 0, rabbit_nodes, persistent_cluster_id, []),
             relay_pool_size => 1, reply => false, request_sync => false},
    Registry = {rabbit_mqtt_qos0_registry, node_name(Config, 0)},
    Leaving = rpc(Config, 2, erlang, spawn, [timer, sleep, [infinity]]),
    Registry ! {discover, Leaving, 1, Info},
    await_condition(fun() -> peer_info(Config, 0, 2) =:= Unsynced end),
    ReqId = erpc:send_request(node_name(Config, 0),
                              rabbit_mqtt_qos0_registry, await_peers, [120_000]),
    Rejoined = rpc(Config, 1, erlang, spawn, [timer, sleep, [infinity]]),
    Ref = rpc(Config, 0, ?MODULE, request_ref,
              [[{discover, Rejoined, 1, Info}], node_name(Config, 1)]),
    await_condition(fun() -> peer_info(Config, 0, 1) =:= Unsynced end),
    exit(Leaving, kill),
    await_condition(fun() -> peer_info(Config, 0, 2) =:= undefined end),
    ?assertEqual(no_response, erpc:wait_response(ReqId, 1000)),
    Registry ! {sync_start, Rejoined, Ref},
    Registry ! {sync, Rejoined, [], false},
    ?assertEqual({response, ok}, erpc:wait_response(ReqId, ?TIMEOUT)),
    exit(Rejoined, kill).

%% Registries that cached the old cluster ID accept a registry that started
%% with the new one, and a registry announces a new ID to the other nodes.
%% Synced registries don't send their full state again for a new ID.
cluster_id_change(Config) ->
    NewId = <<"new cluster ID">>,
    ok = rpc(Config, 0, rabbit_runtime_parameters, set_global,
             [<<"internal_cluster_id">>, NewId, <<"acting-user">>]),
    ok = rpc(Config, 2, rabbit_mqtt_qos0_sup, stop, []),
    ok = rpc(Config, 2, rabbit_mqtt_qos0_sup, start, []),
    Sub = spawn_subscriber(Config, 2, [<<"cid.1">>]),
    N2 = node_name(Config, 2),
    await_condition(fun() -> route(Config, 0, <<"cid.1">>) =:= [N2] andalso
                             route(Config, 1, <<"cid.1">>) =:= [N2] end),
    Synced = #{exact_filters => 0, wildcard_filters => 0, synced => true},
    [await_condition(fun() -> peer_info(Config, 2, Peer) =:= Synced end) || Peer <- [0, 1]],

    Nodes = [0, 1, 2],
    [await_condition(fun() -> synced(Config, I, J) end) || I <- Nodes, J <- Nodes, I =/= J],
    Tracers = [rpc(Config, I, ?MODULE, start_sync_tracer,
                   [self(), rpc(Config, I, erlang, whereis, [rabbit_mqtt_qos0_registry])])
               || I <- Nodes],
    NewId2 = <<"another cluster ID">>,
    ok = rpc(Config, 0, rabbit_runtime_parameters, set_global,
             [<<"internal_cluster_id">>, NewId2, <<"acting-user">>]),
    {rabbit_mqtt_qos0_registry, node_name(Config, 0)} ! check,
    [await_condition(fun() -> maps:get(cluster_id, registry_info(Config, I)) =:= NewId2 end)
     || I <- Nodes],
    receive last_sync_chunk -> ct:fail(full_state_sent)
    after 2000 -> ok
    end,
    [T ! stop || T <- Tracers],
    Sub ! stop.

%% Before the feature flag is enabled, QoS 0 subscriptions are stored as bindings. Both
%% kinds of subscriptions work while the flag is being enabled.
enable_feature_flag(Config) ->
    ?assertNot(rabbit_ct_broker_helpers:is_feature_flag_enabled(Config, ?FF)),
    Legacy = connect(<<"legacy">>, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Legacy, <<"ff/1">>, qos0),
    ?assertMatch([_], qos0_queues(Config)),
    ok = rabbit_ct_broker_helpers:enable_feature_flag(Config, ?FF),
    New = connect(<<"new">>, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(New, <<"ff/1">>, qos0),
    {ok, _, [0]} = emqtt:subscribe(Legacy, <<"ff/2">>, qos0),
    ?assertMatch([_], qos0_queues(Config)),
    await_interest(Config, <<"ff.1">>),
    Pub = connect(<<"pub">>, Config, 1, []),
    ok = emqtt:publish(Pub, <<"ff/1">>, <<"m1">>, qos0),
    ok = emqtt:publish(Pub, <<"ff/2">>, <<"m2">>, qos0),
    ok = expect_publishes(Legacy, <<"ff/1">>, [<<"m1">>]),
    ok = expect_publishes(Legacy, <<"ff/2">>, [<<"m2">>]),
    ok = expect_publishes(New, <<"ff/1">>, [<<"m1">>]),
    assert_nothing_received(),
    [ok = emqtt:disconnect(C) || C <- [Legacy, New, Pub]],
    await_condition(fun() -> qos0_queues(Config) =:= [] end).

%% The event exchange plugin publishes events only while `amq.rabbitmq.event'
%% has stored bindings. Its decorator is active for every exchange, but
%% other exchanges keep the registry.
event_exchange(Config) ->
    [EventX, TopicX] = [begin
                            {ok, X} = rpc(Config, 0, rabbit_exchange, lookup,
                                          [rabbit_misc:r(<<"/">>, exchange, Name)]),
                            X
                        end || Name <- [<<"amq.rabbitmq.event">>, <<"amq.topic">>]],
    ?assert(rpc(Config, 0, rabbit_exchange_decorator, needs_stored_bindings, [EventX])),
    ?assertNot(rpc(Config, 0, rabbit_exchange_decorator, needs_stored_bindings, [TopicX])),

    Sub = connect(?FUNCTION_NAME, Config, 0, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"queue/created">>, qos0),
    ?assertMatch([_], qos0_queues(Config)),
    Ch = rabbit_ct_client_helpers:open_channel(Config, 0),
    QName = atom_to_binary(?FUNCTION_NAME),
    #'queue.declare_ok'{} = amqp_channel:call(Ch, #'queue.declare'{queue = QName,
                                                                   durable = true}),
    receive {publish, #{client_pid := Sub,
                        topic := <<"queue/created">>}} -> ok
    after ?TIMEOUT -> ct:fail(missing_event)
    end,
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = QName}),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    ok = emqtt:disconnect(Sub).

%% A node with `qos0_registry' set to `false' stores QoS 0 subscriptions as bindings.
%% Messages published on either node reach both kinds of subscriptions.
qos0_registry_switch(Config) ->
    Off = node_index(Config, 0),
    On = node_index(Config, 1),
    ok = rpc(Config, Off, application, set_env, [rabbitmq_mqtt, qos0_registry, false]),
    try
        Legacy = connect(<<"switch legacy">>, Config, Off, []),
        {ok, _, [0]} = emqtt:subscribe(Legacy, <<"sw/1">>, qos0),
        ?assertMatch([_], qos0_queues(Config)),
        New = connect(<<"switch new">>, Config, On, []),
        {ok, _, [0]} = emqtt:subscribe(New, <<"sw/1">>, qos0),
        ?assertMatch([_], qos0_queues(Config)),
        await_interest(Config, <<"sw.1">>),
        [begin
             Pub = connect(<<"switch pub">>, Config, Node, []),
             ok = emqtt:publish(Pub, <<"sw/1">>, Payload, qos0),
             ok = expect_publishes(Legacy, <<"sw/1">>, [Payload]),
             ok = expect_publishes(New, <<"sw/1">>, [Payload]),
             ok = emqtt:disconnect(Pub)
         end || {Node, Payload} <- [{Off, <<"from off">>}, {On, <<"from on">>}]],
        [ok = emqtt:disconnect(C) || C <- [Legacy, New]],
        await_condition(fun() -> qos0_queues(Config) =:= [] end)
    after
        ok = rpc(Config, Off, application, set_env, [rabbitmq_mqtt, qos0_registry, true])
    end.

%% The routing key words `*' and `#' are wildcards only in binding keys. A
%% routing key containing them is delivered once. The plugin converts `*' to
%% `+' in the topic it delivers.
wildcard_word_in_topic(Config) ->
    Sub = connect(?FUNCTION_NAME, Config, node_index(Config, 0), []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"single/+">>, qos0),
    await_interest(Config, <<"single.x">>),
    [begin
         Pub = connect(<<"pub">>, Config, N, []),
         ok = emqtt:publish(Pub, <<"single/*">>, <<"mqtt">>, qos0),
         ok = expect_publishes(Sub, <<"single/+">>, [<<"mqtt">>]),
         ok = emqtt:disconnect(Pub),
         Ch = rabbit_ct_client_helpers:open_channel(Config, N),
         amqp_channel:call(Ch, #'basic.publish'{exchange = <<"amq.topic">>,
                                                routing_key = <<"single.#">>},
                           #amqp_msg{payload = <<"amqp091">>}),
         ok = expect_publishes(Sub, <<"single/#">>, [<<"amqp091">>]),
         ok = rabbit_ct_client_helpers:close_channel(Ch),
         assert_nothing_received()
     end || N <- lists:seq(0, num_nodes(Config) - 1)],
    ok = emqtt:disconnect(Sub).

%% `lg.*' and `lg.#' have more subscribers than one chunk of
%% `ets:select/3' returns. Each subscriber receives each message once, with
%% all of its matching binding keys.
large_overlapping_filters(Config) ->
    Node = node_index(Config, 0),
    Groups = [{1500, [<<"lg.*">>],
               [{<<"lg.x">>, [<<"lg.*">>]},
                {<<"lg.y">>, [<<"lg.*">>]}]},
              {1200, [<<"lg.*">>, <<"lg.#">>],
               [{<<"lg.x">>, [<<"lg.#">>, <<"lg.*">>]},
                {<<"lg.y">>, [<<"lg.#">>, <<"lg.*">>]},
                {<<"lg.x.y">>, [<<"lg.#">>]}]},
              {3, [<<"lg.*">>, <<"lg.x">>],
               [{<<"lg.x">>, [<<"lg.*">>, <<"lg.x">>]},
                {<<"lg.y">>, [<<"lg.*">>]}]},
              {2, [<<"lg.#">>, <<"lg.x">>],
               [{<<"lg.x">>, [<<"lg.#">>, <<"lg.x">>]},
                {<<"lg.y">>, [<<"lg.#">>]},
                {<<"lg.x.y">>, [<<"lg.#">>]}]},
              {1, [<<"lg.x">>],
               [{<<"lg.x">>, [<<"lg.x">>]}]}],
    Subs = [{rpc(Config, Node, ?MODULE, spawn_annotation_subscribers, [self(), N, BKeys]), PerPublish}
            || {N, BKeys, PerPublish} <- Groups],
    C = connect(?FUNCTION_NAME, Config, Node, [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(C, #{'Subscription-Identifier' => 1},
                                   [{<<"lg/+">>, [{qos, 0}, {nl, true}]}]),
    {ok, _, [0]} = emqtt:subscribe(C, #{'Subscription-Identifier' => 2},
                                   [{<<"lg/#">>, [{qos, 0}]}]),
    await_interest(Config, <<"lg.x">>),
    RKeys = [<<"lg.x">>, <<"lg.y">>, <<"lg.x.y">>],
    Nodes = lists:seq(0, num_nodes(Config) - 1),
    [begin
         Ch = rabbit_ct_client_helpers:open_channel(Config, N),
         [amqp_channel:call(Ch, #'basic.publish'{exchange = <<"amq.topic">>,
                                                 routing_key = RKey},
                            #amqp_msg{payload = RKey})
          || RKey <- RKeys],
         ok = rabbit_ct_client_helpers:close_channel(Ch)
     end || N <- Nodes],
    ok = emqtt:publish(C, <<"lg/x">>, <<"own">>, qos0),
    ?assertEqual([2], receive_subscription_ids(C, <<"own">>)),
    [?assertEqual(Ids, receive_subscription_ids(C, Payload))
     || _ <- Nodes,
        {Payload, Ids} <- [{<<"lg.x">>, [1, 2]}, {<<"lg.y">>, [1, 2]}, {<<"lg.x.y">>, [2]}]],
    assert_nothing_received(),

    Expected = [{Pids, lists:sort(lists:append([PerPublish || _ <- Nodes]) ++
                                  [E || {<<"lg.x">>, _} = E <- PerPublish])}
                || {Pids, PerPublish} <- Subs],
    await_condition(
      fun() ->
              lists:all(fun({Pids, Exp}) ->
                                lists:all(fun(R) -> R =:= Exp end,
                                          rpc(Config, Node, ?MODULE, received, [Pids]))
                        end, Expected)
      end),
    [P ! stop || {Pids, _} <- Subs, P <- Pids],
    ok = emqtt:disconnect(C),
    await_no_interest(Config, <<"lg.x">>).

%% Subscriptions only receive messages published in their own vhost, also
%% when the exchange and the topic filters have the same names.
vhost_isolation(Config) ->
    VHost = <<"qos0-registry-other">>,
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
    Creds = #{<<"/">> => [],
              VHost => [{username, <<VHost/binary, ":guest">>}, {password, <<"guest">>}]},
    Node = node_index(Config, 0),
    Subs = #{V => connect(<<"sub-", V/binary>>, Config, Node, Opts) || V := Opts <- Creds},
    [{ok, _, [0, 0]} = emqtt:subscribe(C, [{<<"iso/x">>, qos0}, {<<"iso/+">>, qos0}])
     || _ := C <- Subs],
    Nodes = lists:seq(0, num_nodes(Config) - 1),
    [await_condition(fun() -> route(Config, N, V, <<"iso.x">>) =/= [] end)
     || N <- Nodes, V := _ <- Creds],
    [begin
         Payload = <<V/binary, "-", (integer_to_binary(N))/binary>>,
         Pub = connect(<<"pub">>, Config, N, Opts),
         ok = emqtt:publish(Pub, <<"iso/x">>, Payload, qos0),
         ok = emqtt:disconnect(Pub),
         ok = expect_publishes(maps:get(V, Subs), <<"iso/x">>, [Payload])
     end || N <- Nodes, V := Opts <- Creds],
    assert_nothing_received(),
    [ok = emqtt:disconnect(C) || _ := C <- Subs],
    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost).

%% Relay processes and unexpected requests don't restart the registry, which
%% would close the connections of its subscribers.
relay_crash_keeps_registry(Config) ->
    Node = node_index(Config, 0),
    Whereis = fun(Name) -> rpc(Config, Node, erlang, whereis, [Name]) end,
    Registry = Whereis(rabbit_mqtt_qos0_registry),
    Sub = connect(?FUNCTION_NAME, Config, Node, []),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"rc/1">>, qos0),
    RelaySup = Whereis(rabbit_mqtt_qos0_relay_sup),
    true = rpc(Config, Node, erlang, exit, [RelaySup, kill]),
    await_condition(fun() -> is_pid(Whereis(rabbit_mqtt_qos0_relay_sup)) andalso
                             Whereis(rabbit_mqtt_qos0_relay_sup) =/= RelaySup end),
    Relay = Whereis(rabbit_mqtt_qos0_relay:name(1)),
    [begin
         ok = rpc(Config, Node, gen_server, cast, [Name, unexpected]),
         ?assertEqual({error, {unexpected_call, unexpected}},
                      rpc(Config, Node, gen_server, call, [Name, unexpected]))
     end || Name <- [rabbit_mqtt_qos0_registry, rabbit_mqtt_qos0_relay:name(1)]],
    ?assertEqual(Registry, Whereis(rabbit_mqtt_qos0_registry)),
    ?assertEqual(Relay, Whereis(rabbit_mqtt_qos0_relay:name(1))),
    Pub = connect(<<"pub">>, Config, Node, []),
    ok = emqtt:publish(Pub, <<"rc/1">>, <<"m1">>, qos0),
    ok = expect_publishes(Sub, <<"rc/1">>, [<<"m1">>]),
    [ok = emqtt:disconnect(C) || C <- [Sub, Pub]].

discover_from_other_cluster(Config) ->
    Registry = {rabbit_mqtt_qos0_registry, node_name(Config, 0)},
    Registry ! {discover, self(), 1, #{cluster_id => <<"other cluster">>,
                                       relay_pool_size => 1,
                                       reply => false,
                                       request_sync => false}},
    #{peers := Peers} = gen_server:call(Registry, info),
    ?assertNot(is_map_key(node(), Peers)).

metrics(Config) ->
    Node = node_index(Config, 0),
    #{subscriptions := Subs0} = qos0_counters(Config, Node),
    Sub = spawn_subscriber(Config, Node, [<<"m.1">>, <<"m.2">>, <<"m.*">>]),
    ?assertMatch(#{subscriptions := N} when N =:= Subs0 + 3, qos0_counters(Config, Node)),
    Sub ! stop,
    await_condition(fun() -> maps:get(subscriptions, qos0_counters(Config, Node)) =:= Subs0 end),
    Metrics = rpc(Config, Node, rabbit_global_counters, prometheus_format, []),
    Labels = #{queue_type => rabbit_mqtt_qos0_queue},
    ?assertMatch(#{type := gauge, values := #{Labels := _}},
                 maps:get(<<"mqtt_qos0_subscriptions">>, Metrics)),
    ?assertMatch(#{type := counter, values := #{Labels := _}},
                 maps:get(<<"mqtt_qos0_relay_messages_received_total">>, Metrics)),
    #{type := counter, values := Dropped} =
        maps:get(<<"mqtt_qos0_relay_messages_dropped_total">>, Metrics),
    ?assertEqual(lists:sort([Labels#{reason => fair}, Labels#{reason => hard_limit}]),
                 lists:sort(maps:keys(Dropped))).

%% A connection with more filters than one clean up step deletes is cleaned
%% up in several steps, on its node and on the other nodes.
cleanup_many_filters(Config) ->
    Tables0 = table_sizes(Config),
    Peers0 = filters_of_node_0(Config),
    Keys = [<<"many.", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 5000)] ++
           [<<"many.*.", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 1000)],
    Sub = spawn_subscriber(Config, 0, Keys),
    await_condition(fun() ->
                            filters_of_node_0(Config) =:=
                            [{E + 5000, W + 1000} || {E, W} <- Peers0]
                    end),
    Sub ! stop,
    await_condition(fun() ->
                            table_sizes(Config) =:= Tables0 andalso
                            filters_of_node_0(Config) =:= Peers0
                    end),
    ?assertEqual(0, maps:get(cleanup_backlog, registry_info(Config, 0))).

table_sizes(Config) ->
    [rpc(Config, 0, ets, info, [T, size])
     || T <- [rabbit_mqtt_qos0_exact, rabbit_mqtt_qos0_trie, rabbit_mqtt_qos0_trie_bindings,
              rabbit_mqtt_qos0_filters, rabbit_mqtt_qos0_wildcards, rabbit_mqtt_qos0_pids,
              rabbit_mqtt_qos0_pid_filters]].

%% The exact and wildcard filters that the other nodes have of node 0.
filters_of_node_0(Config) ->
    [{E, W} || N <- lists:seq(1, num_nodes(Config) - 1),
               #{exact_filters := E, wildcard_filters := W} <- [peer_info(Config, N, 0)]].

%% When the estimated wait is above the maximum, the publisher that took at
%% least its fair share is dropped, and the other publisher is not.
relay_fair_dropping(_Config) ->
    Msgs = [{probe, 1}] ++
           lists:append(lists:duplicate(10, lists:duplicate(500, {flood, 1}) ++ [{probe, 1}])),
    #{probe := Probe, flood := #{fair := DroppedFair}} = relay_decision_counts(Msgs, 1, 0),
    ?assertEqual(#{deliver => 11}, Probe),
    ?assert(DroppedFair > 3000).

%% Fair shares are in time, so the publisher whose messages take longer to
%% deliver is dropped, and not the publisher that sends more messages.
relay_expensive_publisher(_Config) ->
    Msgs = [{narrow, 1}] ++
           lists:append(lists:duplicate(100, [{wide, 1000} | lists:duplicate(50, {narrow, 1})])),
    #{narrow := Narrow, wide := #{fair := DroppedFair}} = relay_decision_counts(Msgs, 1, 0),
    ?assertEqual(#{deliver => 5001}, Narrow),
    ?assert(DroppedFair >= 50).

%% Above ten times the maximum estimated wait, messages of publishers that
%% are new in the interval are dropped.
relay_new_publishers(_Config) ->
    Decisions = rabbit_mqtt_qos0_relay:replay([{N, 1} || N <- lists:seq(1, 20_000)], 1, 0),
    ?assert(length([D || D <- Decisions, D =:= fair]) > 5000).

%% Above the hard limit, all messages are dropped. Above half of it, the only
%% publisher always has its fair share, so it's dropped for fairness.
relay_hard_limit(Config) ->
    Node = node_index(Config, 0),
    Sub = spawn_subscriber(Config, Node, [<<"flood">>]),
    Counters0 = qos0_counters(Config, Node),
    #{delivered := Delivered,
      dropped_fair := DroppedFair,
      dropped_hard_limit := DroppedHard} =
        rpc(Config, Node, ?MODULE, fill_relay, [1, lists:duplicate(1000, flood), 0, 500]),
    ?assert(DroppedHard >= 400),
    ?assert(DroppedFair >= 200),
    ?assert(Delivered >= 200),
    ?assertEqual(1000, Delivered + DroppedFair + DroppedHard),
    ?assertEqual(#{received => 1000, fair => DroppedFair, hard_limit => DroppedHard},
                 counter_deltas(Counters0, qos0_counters(Config, Node))),
    Sub ! stop.

%% Small messages fill the mailbox long before they reach the maximum wait.
%% Above half of the hard limit, the publishers that took their fair share are
%% dropped, and the other publisher is not.
relay_hard_limit_fair(_Config) ->
    Floods = [flood1, flood2, flood3],
    Round = [{probe, 1} | lists:append(lists:duplicate(33, [{F, 1} || F <- Floods]))],
    Msgs = lists:append(lists:duplicate(30, Round)),
    #{probe := Probe} = Counts = relay_decision_counts(Msgs, 60_000, 4000),
    ?assertEqual(#{deliver => 30}, Probe),
    [?assert(maps:get(fair, maps:get(F, Counts)) > 250) || F <- Floods].

relay_limits_disabled(Config) ->
    Node = node_index(Config, 0),
    Sub = spawn_subscriber(Config, Node, [<<"flood">>, <<"probe">>]),
    Msgs = [probe] ++ lists:duplicate(1000, flood) ++ lists:duplicate(4, probe),
    #{delivered := 1005,
      dropped_fair := 0,
      dropped_hard_limit := 0} = rpc(Config, Node, ?MODULE, fill_relay, [1, Msgs, 0, 0]),
    ?assertEqual(#{<<"probe">> => 5, <<"flood">> => 1000}, subscriber_counts(Sub)),
    Sub ! stop.

%% An idle relay process doesn't run at all, and still delivers the next message.
relay_idle(Config) ->
    Node = node_index(Config, 0),
    Sub = spawn_subscriber(Config, Node, [<<"idle">>]),
    Pid = rpc(Config, Node, ?MODULE, restart_relay, [1, []]),
    ok = rpc(Config, Node, ?MODULE, relay_deliver, [Pid, <<"idle">>]),
    Reductions = fun() ->
                         {reductions, R} = rpc(Config, Node, erlang, process_info,
                                               [Pid, reductions]),
                         R
                 end,
    rabbit_ct_helpers:await_condition_with_retries(
      fun() ->
              R0 = Reductions(),
              timer:sleep(1500),
              R0 =:= Reductions()
      end, 10),
    ok = rpc(Config, Node, ?MODULE, relay_deliver, [Pid, <<"idle">>]),
    await_condition(fun() -> subscriber_counts(Sub) =:= #{<<"idle">> => 2} end),
    {status, Pid, _, [_, _, _, _, Misc]} = rpc(Config, Node, sys, get_status, [Pid]),
    ?assertMatch([#{mode := normal, publishers := N, delivered := 2}] when is_integer(N),
                 [S || {data, [{"State", S}]} <- Misc]),
    Sub ! stop.

%% -------------------------------------------------------------------
%% Helpers
%% -------------------------------------------------------------------

relay_deliver(Pid, RoutingKey) ->
    XName = rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>),
    Pid ! {deliver, self(), {<<"/">>, <<"amq.topic">>}, mc_msg(XName, RoutingKey)},
    ok.

%% Runs on the broker node. Restarts relay process `Index' with the given
%% limits and fills its mailbox before it handles the first message. Each
%% atom in `Msgs' names both a publisher and the routing key of its message.
fill_relay(Index, Msgs, MaxWait, HardLimit) ->
    Env = [{K, application:get_env(rabbitmq_mqtt, K, undefined)}
           || K <- [qos0_relay_max_wait_ms, qos0_relay_mailbox_hard_limit]],
    Pid = restart_relay(Index, [{qos0_relay_max_wait_ms, MaxWait},
                                 {qos0_relay_mailbox_hard_limit, HardLimit}]),
    ok = sys:suspend(Pid),
    XName = rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>),
    XSrc = {<<"/">>, <<"amq.topic">>},
    Publishers = #{P => {spawn(fun() -> ok end), mc_msg(XName, atom_to_binary(P))}
                   || P <- lists:usort(Msgs)},
    lists:foreach(fun(P) ->
                          {FakePid, Msg} = maps:get(P, Publishers),
                          Pid ! {deliver, FakePid, XSrc, Msg}
                  end, Msgs),
    ok = sys:resume(Pid),
    await_empty_mailbox(Pid),
    Info = rabbit_mqtt_qos0_relay:info(Index),
    _ = restart_relay(Index, Env),
    Info.

restart_relay(Index, Env) ->
    [ok = application:set_env(rabbitmq_mqtt, K, V) || {K, V} <- Env],
    Id = {rabbit_mqtt_qos0_relay, Index},
    ok = supervisor:terminate_child(rabbit_mqtt_qos0_relay_sup, Id),
    {ok, Pid} = supervisor:restart_child(rabbit_mqtt_qos0_relay_sup, Id),
    Pid.

count_discovers(Pid, From) ->
    {messages, Msgs} = process_info(Pid, messages),
    length([M || {discover, F, _, _} = M <- Msgs, F =:= From]).

%% Runs on the broker node. Sends `Msgs' to the registry, and returns the
%% reference with which it then requests the full state of the registry on
%% `Node'.
request_ref(Msgs, Node) ->
    Registry = whereis(rabbit_mqtt_qos0_registry),
    1 = erlang:trace(Registry, true, [send]),
    lists:foreach(fun(Msg) -> Registry ! Msg end, Msgs),
    receive
        {trace, Registry, send, {discover, _, _, #{request_sync := Ref}}, {_, Node}}
          when is_reference(Ref) ->
            1 = erlang:trace(Registry, false, [send]),
            Ref
    after ?TIMEOUT ->
            exit(no_request)
    end.

received_full_state(Pid, From) ->
    {messages, Msgs} = process_info(Pid, messages),
    lists:member({sync, From, [], false}, Msgs).

start_sync_tracer(Parent, Registry) ->
    Tracer = spawn(fun() -> sync_tracer(Parent) end),
    1 = erlang:trace(Registry, true, ['receive', {tracer, Tracer}]),
    Tracer.

sync_tracer(Parent) ->
    receive
        {trace, _, 'receive', {sync, _, [], false}} ->
            Parent ! last_sync_chunk,
            sync_tracer(Parent);
        {trace, _, 'receive', _} ->
            sync_tracer(Parent);
        stop ->
            ok
    end.

await_empty_mailbox(Pid) ->
    case process_info(Pid, message_queue_len) of
        {message_queue_len, 0} ->
            _ = sys:get_state(Pid),
            ok;
        _ ->
            timer:sleep(10),
            await_empty_mailbox(Pid)
    end.

mc_msg(XName, RoutingKey) ->
    Content = rabbit_basic:build_content(#'P_basic'{}, <<"payload">>),
    {ok, Msg} = mc_amqpl:message(XName, RoutingKey, Content),
    Msg.

%% A process on the broker node that subscribes like a connection and
%% counts the messages it receives per routing key.
spawn_subscriber(Config, Node, BindingKeys) ->
    Pid = rpc(Config, Node, ?MODULE, spawn_subscriber, [self(), BindingKeys]),
    receive {subscribed, Pid} -> Pid
    after ?TIMEOUT -> ct:fail(subscribe_timeout)
    end.

spawn_subscriber(Parent, BindingKeys) ->
    spawn(?MODULE, subscriber, [Parent, BindingKeys]).

subscriber(Parent, BindingKeys) ->
    _ = erlang:monitor(process, Parent),
    XName = rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>),
    [ok = rabbit_mqtt_qos0_registry:subscribe(XName, BKey) || BKey <- BindingKeys],
    Parent ! {subscribed, self()},
    subscriber_loop(#{}).

subscriber_loop(Counts) ->
    receive
        {'$gen_cast', {queue_event, rabbit_mqtt_qos0_queue, {_, _, _, _, Msg}}} ->
            [RKey] = mc:routing_keys(Msg),
            subscriber_loop(maps:update_with(RKey, fun(N) -> N + 1 end, 1, Counts));
        {counts, From} ->
            From ! {counts, self(), Counts},
            subscriber_loop(Counts);
        {'DOWN', _, process, _, _} ->
            ok;
        stop ->
            ok
    end.

subscriber_counts(Pid) ->
    Pid ! {counts, self()},
    receive {counts, Pid, Counts} -> Counts
    after ?TIMEOUT -> ct:fail(counts_timeout)
    end.

qos0_counters(Config, Node) ->
    Overview = rpc(Config, Node, rabbit_global_counters, overview, []),
    Labels = #{queue_type => rabbit_mqtt_qos0_queue},
    #{mqtt_qos0_relay_messages_received_total := Received,
      mqtt_qos0_subscriptions := Subscriptions} = maps:get(Labels, Overview),
    #{received => Received,
      subscriptions => Subscriptions,
      fair => dropped(Labels#{reason => fair}, Overview),
      hard_limit => dropped(Labels#{reason => hard_limit}, Overview)}.

dropped(Labels, Overview) ->
    maps:get(mqtt_qos0_relay_messages_dropped_total, maps:get(Labels, Overview)).

relay_decision_counts(Msgs, MaxWaitMs, HardLimit) ->
    Decisions = rabbit_mqtt_qos0_relay:replay(Msgs, MaxWaitMs, HardLimit),
    lists:foldl(fun({{Publisher, _CostUs}, Decision}, Acc) ->
                        maps:update_with(
                          Publisher,
                          fun(C) -> maps:update_with(Decision, fun(N) -> N + 1 end, 1, C) end,
                          #{Decision => 1}, Acc)
                end, #{}, lists:zip(Msgs, Decisions)).

counter_deltas(Before, After) ->
    #{K => maps:get(K, After) - maps:get(K, Before) || K <- [received, fair, hard_limit]}.

spawn_annotation_subscribers(Owner, N, BindingKeys) ->
    Pids = [spawn(?MODULE, annotation_subscriber, [self(), Owner, BindingKeys])
            || _ <- lists:seq(1, N)],
    [receive {subscribed, P} -> ok
     after ?TIMEOUT -> error(subscribe_timeout)
     end || P <- Pids],
    Pids.

annotation_subscriber(Parent, Owner, BindingKeys) ->
    _ = erlang:monitor(process, Owner),
    XName = rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>),
    [ok = rabbit_mqtt_qos0_registry:subscribe(XName, BKey) || BKey <- BindingKeys],
    Parent ! {subscribed, self()},
    annotation_subscriber_loop([]).

annotation_subscriber_loop(Received) ->
    receive
        {'$gen_cast', {queue_event, rabbit_mqtt_qos0_queue, {_, _, _, _, Msg}}} ->
            [RKey] = mc:routing_keys(Msg),
            BKeys = lists:sort(mc:get_annotation(binding_keys, Msg)),
            annotation_subscriber_loop([{RKey, BKeys} | Received]);
        {received, From} ->
            From ! {received, self(), lists:sort(Received)},
            annotation_subscriber_loop(Received);
        {'DOWN', _, process, _, _} ->
            ok;
        stop ->
            ok
    end.

%% Returns the routing and binding keys of the messages each subscriber received.
received(Pids) ->
    [begin
         P ! {received, self()},
         receive {received, P, Received} -> Received
         after ?TIMEOUT -> error(received_timeout)
         end
     end || P <- Pids].

amqp10_open(Config, Node) ->
    Port = rabbit_ct_broker_helpers:get_node_config(Config, Node, tcp_port_amqp),
    OpnConf = #{address => ?config(rmq_hostname, Config),
                port => Port,
                container_id => <<"amqp10-client">>,
                sasl => {plain, <<"guest">>, <<"guest">>}},
    {ok, Connection} = amqp10_client:open_connection(OpnConf),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {Connection, Session}.

amqp10_publish(Config, Node, RoutingKey, Payload) ->
    amqp10_publish(Config, Node, <<"amq.topic">>, RoutingKey, Payload).

amqp10_publish(Config, Node, Exchange, RoutingKey, Payload) ->
    {Connection, Session} = amqp10_open(Config, Node),
    Address = rabbitmq_amqp_address:exchange(Exchange, RoutingKey),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Address, unsettled),
    receive {amqp10_event, {link, Sender, credited}} -> ok
    after ?TIMEOUT -> ct:fail(credited_timeout)
    end,
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"tag">>, Payload, false)),
    receive {amqp10_disposition, {accepted, <<"tag">>}} -> ok
    after ?TIMEOUT -> ct:fail(settled_timeout)
    end,
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection).

receive_subscription_ids(Client, Payload) ->
    receive {publish, #{client_pid := Client,
                        payload := Payload,
                        properties := Props}} ->
                case maps:get('Subscription-Identifier', Props, []) of
                    Id when is_integer(Id) -> [Id];
                    Ids -> lists:sort(Ids)
                end
    after ?TIMEOUT -> ct:fail({missing_publish, Payload})
    end.

collect_publishes(Acc) ->
    receive {publish, #{client_pid := C, topic := T, payload := P}} ->
                Seq = binary_to_integer(P),
                collect_publishes(maps:update_with({C, T}, fun(L) -> [Seq | L] end,
                                                   [Seq], Acc))
    after 2000 -> Acc
    end.

assert_nothing_received() ->
    receive {publish, _} = Unexpected -> ct:fail({unexpected, Unexpected})
    after 300 -> ok
    end.

%% Waits until every node routes `RoutingKey' to a registry subscription.
await_interest(Config, RoutingKey) ->
    [await_condition(fun() -> route(Config, N, RoutingKey) =/= [] end)
     || N <- lists:seq(0, num_nodes(Config) - 1)],
    ok.

await_no_interest(Config, RoutingKey) ->
    [await_condition(fun() -> route(Config, N, RoutingKey) =:= [] end)
     || N <- lists:seq(0, num_nodes(Config) - 1)],
    ok.

%% Returns the nodes to which node `Node' routes `RoutingKey'.
route(Config, Node, RoutingKey) ->
    route(Config, Node, <<"/">>, RoutingKey).

route(Config, Node, VHost, RoutingKey) ->
    XName = rabbit_misc:r(VHost, exchange, <<"amq.topic">>),
    case rpc(Config, Node, rabbit_mqtt_qos0_registry, route, [XName, [RoutingKey]]) of
        [] ->
            [];
        [{_QName, #{target := Target}}] ->
            {qos0_route, _XSrc, Local, Peers} = amqqueue:get_route_data(Target),
            Nodes = [N || {N, _PoolSize} <- Peers],
            lists:sort(case Local of
                           true -> [node_name(Config, Node) | Nodes];
                           false -> Nodes
                       end)
    end.

registry_info(Config, Node) ->
    rpc(Config, Node, rabbit_mqtt_qos0_registry, info, []).

peer_info(Config, Node, Peer) ->
    #{peers := Peers} = registry_info(Config, Node),
    PeerName = node_name(Config, Peer),
    case Peers of
        #{PeerName := Info} ->
            maps:with([exact_filters, wildcard_filters, synced], Info);
        _ ->
            undefined
    end.

synced(Config, Node, Peer) ->
    case peer_info(Config, Node, Peer) of
        #{synced := Synced} -> Synced;
        undefined -> false
    end.

remote_wildcards(Config, Index) ->
    rpc(Config, Index, ets, tab2list, [rabbit_mqtt_qos0_remote_wildcards]).

remote_table_sizes(Config, Index) ->
    [rpc(Config, Index, ets, info, [T, size])
     || T <- [rabbit_mqtt_qos0_remote_exact, rabbit_mqtt_qos0_remote_trie,
              rabbit_mqtt_qos0_remote_trie_bindings]].

qos0_queues(Config) ->
    [Q || Q <- rpc(Config, 0, rabbit_amqqueue, list, []),
          amqqueue:get_type(Q) =:= rabbit_mqtt_qos0_queue].

node_name(Config, Node) ->
    rabbit_ct_broker_helpers:get_node_config(Config, Node, nodename).

num_nodes(Config) ->
    length(rabbit_ct_broker_helpers:get_node_configs(Config, nodename)).

%% Maps a node index to an existing node, so that the tests also run on a
%% single node.
node_index(Config, I) ->
    I rem num_nodes(Config).
