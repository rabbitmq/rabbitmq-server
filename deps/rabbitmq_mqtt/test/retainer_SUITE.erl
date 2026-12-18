%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(retainer_SUITE).
-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-import(util, [connect/2, connect/3,
               expect_publishes/3
              ]).

all() ->
    [
     {group, v4},
     {group, v5},
     {group, cluster}
    ].

groups() ->
    [
     {v4, [], sub_groups()},
     {v5, [], sub_groups()},
     {cluster, [], [{dets, [], cluster_tests()},
                    {ets, [], cluster_tests()}]}
    ].

cluster_tests() ->
    [delete_vhost,
     late_cleanup_after_recreate,
     delete_vhost_while_node_down,
     delete_vhost_without_plugin].

sub_groups() ->
    [
     {dets, [shuffle], tests() ++ [recover_after_migration_cleanup,
                                    durable_write_failure, durable_quota_rejection,
                                    durable_in_flight_bytes_rejection]},
     {ets, [shuffle], tests() ++ [legacy_store_accepts_qos1]},
     {noop, [shuffle], [does_not_retain]}
    ].

tests() ->
    [
     coerce_configuration_data,
     should_translate_amqp2mqtt_on_publish,
     should_translate_amqp2mqtt_on_retention,
     should_translate_amqp2mqtt_on_retention_search,
     delete_vhost_long_name,
     delete_orphaned_storage,
     delete_orphaned_storage_with_stale_projection
    ].

suite() ->
    [{timetrap, {minutes, 2}}].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config.

end_per_suite(Config) ->
    Config.

init_per_group(cluster, Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "nodes of the older version do not delete retained message stores"};
        false ->
            rabbit_ct_helpers:set_config(Config, [{rmq_nodes_count, 3}, {mqtt_version, v4}])
    end;
init_per_group(G, Config)
  when G =:= v4;
       G =:= v5 ->
    rabbit_ct_helpers:set_config(Config, {mqtt_version, G});
init_per_group(Group, Config0) ->
    Suffix = rabbit_ct_helpers:testcase_absname(Config0, "", "-"),
    Config = rabbit_ct_helpers:set_config(
               Config0, [{rmq_nodename_suffix, Suffix},
                         {start_rmq_with_plugins_disabled, true}
                        ]),
    Mod = list_to_atom("rabbit_mqtt_retained_msg_store_" ++ atom_to_list(Group)),
    Env = [{rabbitmq_mqtt, [{retained_message_store, Mod}]},
           {rabbit, [
                     {default_user, "guest"},
                     {default_pass, "guest"},
                     {default_vhost, "/"},
                     {default_permissions, [".*", ".*", ".*"]}
                    ]}],
    Config1 = rabbit_ct_helpers:run_setup_steps(
                Config,
                [fun(Conf) -> rabbit_ct_helpers:merge_app_env(Conf, Env) end] ++
                    rabbit_ct_broker_helpers:setup_steps() ++
                    rabbit_ct_client_helpers:setup_steps()),
    util:enable_plugin(Config1, rabbitmq_mqtt),
    Config1.

end_per_group(G, Config)
  when G =:= v4;
       G =:= v5;
       G =:= cluster ->
    Config;
end_per_group(_, Config) ->
    rabbit_ct_helpers:run_teardown_steps(
      Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config)
  when Testcase =:= durable_quota_rejection;
       Testcase =:= durable_in_flight_bytes_rejection ->
    ok = rpc(Config, application, unset_env,
             [rabbitmq_mqtt, retained_message_store_max_in_flight_bytes]),
    ok = set_limits(Config, 100_000, 1_073_741_824),
    rabbit_ct_helpers:testcase_finished(Config, Testcase);
end_per_testcase(recover_after_migration_cleanup = Testcase, Config) ->
    _ = rabbit_ct_broker_helpers:delete_vhost(Config, atom_to_binary(Testcase)),
    rabbit_ct_helpers:testcase_finished(Config, Testcase);
end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).


%% -------------------------------------------------------------------
%% Testsuite cases
%% -------------------------------------------------------------------

coerce_configuration_data(Config) ->
    C = connect(atom_to_binary(?FUNCTION_NAME), Config, [{ack_timeout, 1}]),

    {ok, _, _} = emqtt:subscribe(C, <<"TopicA">>, qos0),
    ok = emqtt:publish(C, <<"TopicA">>, <<"Payload">>),
    ok = expect_publishes(C, <<"TopicA">>, [<<"Payload">>]),

    ok = emqtt:disconnect(C).

%% -------------------------------------------------------------------
%% When a client is subscribed to TopicA/Device.Field and another
%% client publishes to TopicA/Device.Field the client should be
%% sent messages for the translated topic (TopicA/Device/Field)
%% -------------------------------------------------------------------
should_translate_amqp2mqtt_on_publish(Config) ->
    C = connect(atom_to_binary(?FUNCTION_NAME), Config, [{ack_timeout, 1}]),
    %% there's an active consumer
    {ok, _, _} = emqtt:subscribe(C, <<"TopicA/Device.Field">>, qos1),
    ok = emqtt:publish(C, <<"TopicA/Device.Field">>, #{},  <<"Payload">>, [{retain, true}]),
    ok = expect_publishes(C, <<"TopicA/Device/Field">>, [<<"Payload">>]),
    ok = emqtt:disconnect(C).

%% -------------------------------------------------------------------
%% If a client publishes a retained message to TopicA/Device.Field and another
%% client subscribes to TopicA/Device.Field the client should be
%% sent the retained message for the translated topic (TopicA/Device/Field)
%% -------------------------------------------------------------------
should_translate_amqp2mqtt_on_retention(Config) ->
    C = connect(atom_to_binary(?FUNCTION_NAME), Config, [{ack_timeout, 1}]),
    %% publish with retain = true before a consumer comes around
    ok = emqtt:publish(C, <<"TopicA/Device.Field">>, #{},  <<"Payload">>, [{retain, true}]),
    {ok, _, _} = emqtt:subscribe(C, <<"TopicA/Device.Field">>, qos1),
    ok = expect_publishes(C, <<"TopicA/Device/Field">>, [<<"Payload">>]),
    ok = emqtt:disconnect(C).

%% -------------------------------------------------------------------
%% If a client publishes a retained message to TopicA/Device.Field and another
%% client subscribes to TopicA/Device/Field the client should be
%% sent retained message for the translated topic (TopicA/Device/Field)
%% -------------------------------------------------------------------
should_translate_amqp2mqtt_on_retention_search(Config) ->
    C = connect(atom_to_binary(?FUNCTION_NAME), Config, [{ack_timeout, 1}]),
    ok = emqtt:publish(C, <<"TopicA/Device.Field">>, #{},  <<"Payload">>, [{retain, true}]),
    {ok, _, _} = emqtt:subscribe(C, <<"TopicA/Device/Field">>, qos1),
    ok = expect_publishes(C, <<"TopicA/Device/Field">>, [<<"Payload">>]),
    ok = emqtt:disconnect(C).

does_not_retain(Config) ->
    C = connect(atom_to_binary(?FUNCTION_NAME), Config, [{ack_timeout, 1}]),
    {ok, _} = emqtt:publish(C, <<"TopicA/Device.Field">>, #{}, <<"Payload">>,
                            [{retain, true}, {qos, 1}]),
    {ok, _, _} = emqtt:subscribe(C, <<"TopicA/Device.Field">>, qos1),
    ok = expect_nothing(),
    ok = emqtt:disconnect(C).

recover_after_migration_cleanup(Config) ->
    Topic = VHost2 = atom_to_binary(?FUNCTION_NAME),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost2),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost2),
    Creds2 = [{username, <<VHost2/binary, ":guest">>}, {password, <<"guest">>}],
    Cases = [{[], <<"payload-1">>}, {Creds2, <<"payload-2">>}],
    [begin
         C = connect(Payload, Config, Creds),
         {ok, _} = emqtt:publish(C, Topic, Payload, [{retain, true}, {qos, 1}]),
         ok = emqtt:disconnect(C)
     end || {Creds, Payload} <- Cases],
    ok = rpc(Config, rabbit_khepri, khepri_db_migration_post_enable,
             [#{feature_name => khepri_db, enabled => true}]),
    ok = rabbit_ct_broker_helpers:restart_node(Config, 0),
    rabbit_ct_broker_helpers:enable_plugin(Config, 0, rabbitmq_mqtt),
    [begin
         C = connect(<<"sub-", Payload/binary>>, Config, Creds),
         {ok, _, _} = emqtt:subscribe(C, Topic, qos1),
         ok = expect_publishes(C, Topic, [Payload]),
         ok = emqtt:disconnect(C)
     end || {Creds, Payload} <- Cases].

delete_vhost(Config) ->
    delete_vhost(Config, atom_to_binary(?FUNCTION_NAME)).

delete_vhost_long_name(Config) ->
    delete_vhost(Config, binary:copy(<<"v">>, 256)).

delete_vhost(Config, VHost) ->
    Topic = Payload = ClientId = atom_to_binary(?FUNCTION_NAME),
    Creds = [{username, <<VHost/binary, ":guest">>},
             {password, <<"guest">>}],
    Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
    lists:foreach(
      fun(Node) ->
              C1 = util:connect(<<ClientId/binary, "-", (atom_to_binary(Node))/binary>>,
                                Config, Node, Creds),
              {ok, _} = emqtt:publish(C1, Topic, Payload, [{retain, true}, {qos, 1}]),
              {ok, _, _} = emqtt:subscribe(C1, Topic, qos1),
              ok = expect_publishes(C1, Topic, [Payload]),
              ok = emqtt:disconnect(C1)
      end, Nodes),

    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost),
    lists:foreach(
      fun(Node) ->
              ?awaitMatch(false,
                          lists:keymember(VHost, 1, rabbit_ct_broker_helpers:rpc(
                                                      Config, Node, supervisor, which_children,
                                                      [rabbit_mqtt_retainer_sup])),
                          30_000),
              Dir = rabbit_ct_broker_helpers:rpc(Config, Node, rabbit, data_dir, []),
              lists:foreach(
                fun(Suffix) ->
                        Path = rabbit_ct_broker_helpers:rpc(
                                 Config, Node, rabbit_mqtt_util, path_for, [Dir, VHost, Suffix]),
                        ?assertNot(rabbit_ct_broker_helpers:rpc(
                                     Config, Node, filelib, is_file, [Path]))
                end, [".ets", ".dets"])
      end, Nodes),

    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
    lists:foreach(
      fun(Node) ->
              C2 = util:connect(<<ClientId/binary, "-", (atom_to_binary(Node))/binary>>,
                                Config, Node, Creds),
              {ok, _, _} = emqtt:subscribe(C2, Topic, qos1),
              ok = expect_nothing(),
              ok = emqtt:disconnect(C2)
      end, Nodes),
    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost).

delete_orphaned_storage(Config) ->
    Dir = rpc(Config, rabbit, data_dir, []),
    Orphaned = [rabbit_mqtt_util:path_for(Dir, <<"deleted vhost">>, Suffix)
                || Suffix <- [".ets", ".dets", ".dets.TMP"]],
    RepairFile = rabbit_mqtt_util:path_for(Dir, <<"/">>, ".dets.TMP"),
    [ok = rpc(Config, file, write_file, [P, <<>>]) || P <- [RepairFile | Orphaned]],
    Kept = [P || P <- [RepairFile | [rabbit_mqtt_util:path_for(Dir, <<"/">>, Suffix)
                                     || Suffix <- [".ets", ".dets"]]],
                 rpc(Config, filelib, is_file, [P])],
    ok = rpc(Config, rabbit_mqtt_retainer_sup, delete_orphaned_storage, []),
    ?assertEqual([], [P || P <- Orphaned, rpc(Config, filelib, is_file, [P])]),
    ?assertEqual(Kept, [P || P <- Kept, rpc(Config, filelib, is_file, [P])]),
    ok = rpc(Config, file, delete, [RepairFile]).

delete_orphaned_storage_with_stale_projection(Config) ->
    VHost = atom_to_binary(?FUNCTION_NAME),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    _ = rpc(Config, rabbit_mqtt_retainer_sup, start_child_for_vhost, [VHost]),
    ok = rpc(Config, supervisor, terminate_child, [rabbit_mqtt_retainer_sup, VHost]),
    Dir = rpc(Config, rabbit, data_dir, []),
    [Path] = [P || Suffix <- [".ets", ".dets"],
                   P <- [rabbit_mqtt_util:path_for(Dir, VHost, Suffix)],
                   rpc(Config, filelib, is_file, [P])],
    rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc(Config, meck, new, [rabbit_db_vhost, [no_link, passthrough]]),
    try
        ok = rpc(Config, meck, expect, [rabbit_db_vhost, list, 0, [<<"/">>]]),
        ok = rpc(Config, rabbit_mqtt_retainer_sup, delete_orphaned_storage, []),
        ?assert(rpc(Config, filelib, is_file, [Path]))
    after
        ok = rpc(Config, meck, unload, [rabbit_db_vhost])
    end,
    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost).

delete_vhost_without_plugin(Config) ->
    VHost = Topic = Payload = ClientId = atom_to_binary(?FUNCTION_NAME),
    Creds = [{username, <<VHost/binary, ":guest">>}, {password, <<"guest">>}],
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
    C1 = util:connect(ClientId, Config, 1, Creds),
    {ok, _} = emqtt:publish(C1, Topic, Payload, [{retain, true}, {qos, 1}]),
    ok = emqtt:disconnect(C1),
    ok = rabbit_ct_broker_helpers:disable_plugin(Config, 1, rabbitmq_mqtt),
    try
        ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost),
        Dir = rabbit_ct_broker_helpers:rpc(Config, 1, rabbit, data_dir, []),
        [?awaitMatch(false, rabbit_ct_broker_helpers:rpc(
                              Config, 1, filelib, is_file,
                              [rabbit_mqtt_util:path_for(Dir, VHost, Suffix)]),
                     30_000) || Suffix <- [".ets", ".dets"]]
    after
        ok = rabbit_ct_broker_helpers:enable_plugin(Config, 1, rabbitmq_mqtt)
    end,
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
    C2 = util:connect(ClientId, Config, 1, Creds),
    {ok, _, _} = emqtt:subscribe(C2, Topic, qos1),
    ok = expect_nothing(),
    ok = emqtt:disconnect(C2),
    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost).

late_cleanup_after_recreate(Config) ->
    VHost = Topic = ClientId = atom_to_binary(?FUNCTION_NAME),
    Creds = [{username, <<VHost/binary, ":guest">>}, {password, <<"guest">>}],
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
    C1 = util:connect(ClientId, Config, 1, Creds),
    {ok, _} = emqtt:publish(C1, Topic, <<"old">>, [{retain, true}, {qos, 1}]),
    ok = emqtt:disconnect(C1),
    ok = rpc(Config, sys, suspend, [rabbit_event]),
    try
        ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost),
        ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
        ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost)
    after
        ok = rpc(Config, sys, resume, [rabbit_event])
    end,
    ?awaitMatch(false,
                lists:keymember(VHost, 1, rabbit_ct_broker_helpers:rpc(
                                            Config, 1, supervisor, which_children,
                                            [rabbit_mqtt_retainer_sup])),
                30_000),
    C2 = util:connect(ClientId, Config, 1, Creds),
    {ok, _, _} = emqtt:subscribe(C2, Topic, qos1),
    ok = expect_nothing(),
    ok = emqtt:disconnect(C2),
    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost).

delete_vhost_while_node_down(Config) ->
    VHost = Topic = Payload = ClientId = atom_to_binary(?FUNCTION_NAME),
    Creds = [{username, <<VHost/binary, ":guest">>}, {password, <<"guest">>}],
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
    C = util:connect(ClientId, Config, 2, Creds),
    {ok, _} = emqtt:publish(C, Topic, Payload, [{retain, true}, {qos, 1}]),
    ok = emqtt:disconnect(C),
    ok = rabbit_ct_broker_helpers:stop_node(Config, 2),
    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:start_node(Config, 2),
    Dir = rabbit_ct_broker_helpers:rpc(Config, 2, rabbit, data_dir, []),
    [Path] = [P || Suffix <- [".ets", ".dets"],
                   P <- [rabbit_mqtt_util:path_for(Dir, VHost, Suffix)],
                   rabbit_ct_broker_helpers:rpc(Config, 2, filelib, is_file, [P])],
    ?assertNot(lists:keymember(VHost, 1, rabbit_ct_broker_helpers:rpc(
                                           Config, 2, supervisor, which_children,
                                           [rabbit_mqtt_retainer_sup]))),
    ok = rabbit_ct_broker_helpers:rpc(Config, 2, rabbit_mqtt_retainer_sup,
                                      delete_orphaned_storage, []),
    ?assertNot(rabbit_ct_broker_helpers:rpc(Config, 2, filelib, is_file, [Path])).
%% -------------------------------------------------------------------
%% Helpers
%% -------------------------------------------------------------------

%% The retainer reads its limits when it starts, so it is restarted here.
%%
%% The store is emptied as well: the tests in this group run in random order and
%% the limits are counted against whatever the store already holds.
set_limits(Config, MaxMessages, MaxSizeBytes) ->
    VHost = <<"/">>,
    ok = rpc(Config, application, set_env,
             [rabbitmq_mqtt, retained_message_store_max_messages, MaxMessages]),
    ok = rpc(Config, application, set_env,
             [rabbitmq_mqtt, retained_message_store_max_size_bytes, MaxSizeBytes]),
    _ = rpc(Config, rabbit_mqtt_retainer_sup, start_child_for_vhost, [VHost]),
    ok = rpc(Config, rabbit_mqtt_retainer_sup, delete_child_for_vhost, [VHost]),
    _ = rpc(Config, rabbit_mqtt_retainer_sup, start_child_for_vhost, [VHost]),
    ok.

rpc(Config, Mod, Fun, Args) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, Mod, Fun, Args).

expect_nothing() ->
    receive
        Unexpected ->
            ct:fail("Unexpected message: ~p", [Unexpected])
    after 1000 ->
              ok
    end.


publish_retained(C, Topic, Props, Payload, _Config) ->
    {ok, _} = emqtt:publish(C, Topic, Props, Payload, [{retain, true}, {qos, 1}]),
    ok.

durable_write_failure(Config) ->
    Mod = rabbit_mqtt_retained_msg_store_dets,
    %% The expectation is a fun of this module, and an earlier case can have restarted the node.
    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(Config, ?MODULE),
    ok = rabbit_ct_broker_helpers:rpc(Config, meck, new, [Mod, [passthrough, no_link]]),
    try
        ok = rabbit_ct_broker_helpers:rpc(Config, meck, expect,
                                         [Mod, store_batch, fun(Writes, State) ->
                                             {State, [{maps:get(ref, W), {error, disk_full}} || W <- Writes]}
                                         end]),
        case ?config(mqtt_version, Config) of
            v4 ->
                assert_retained_publish_disconnects(Config);
            v5 ->
                C = connect(<<"failed-retention">>, Config),
                ?assertMatch({ok, #{reason_code_name := implementation_specific_error}},
                             emqtt:publish(C, <<"durability/failure">>, <<"new">>,
                                           [{qos, 1}, {retain, true}])),
                ok = emqtt:disconnect(C)
        end
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, meck, unload, [Mod])
    end.

durable_quota_rejection(Config) ->
    ok = set_limits(Config, 0, infinity),
    assert_retained_publish_rejected(Config).

durable_in_flight_bytes_rejection(Config) ->
    ok = rpc(Config, application, set_env,
             [rabbitmq_mqtt, retained_message_store_max_in_flight_bytes, 1]),
    ok = set_limits(Config, 100_000, 1_073_741_824),
    assert_retained_publish_rejected(Config).

assert_retained_publish_rejected(Config) ->
    C = connect(<<"rejected-retention">>, Config),
    Topic = <<"durability/rejected">>,
    {ok, Ack} = emqtt:publish(C, Topic, <<"new">>, [{qos, 1}, {retain, true}]),
    case ?config(mqtt_version, Config) of
        v4 -> ?assertMatch(#{reason_code_name := success}, Ack);
        v5 -> ?assertMatch(#{reason_code_name := quota_exceeded}, Ack)
    end,
    {ok, _, _} = emqtt:subscribe(C, Topic, qos1),
    ok = expect_nothing(),
    ok = emqtt:disconnect(C).

legacy_store_accepts_qos1(Config) ->
    C = connect(atom_to_binary(?FUNCTION_NAME), Config),
    Topic = <<"legacy/qos1">>,
    {ok, _} = emqtt:publish(C, Topic, <<"retained">>, [{qos, 1}, {retain, true}]),
    {ok, _, _} = emqtt:subscribe(C, Topic, qos1),
    ok = expect_publishes(C, Topic, [<<"retained">>]),
    {ok, _} = emqtt:publish(C, Topic, <<>>, [{qos, 1}, {retain, true}]),
    ok = expect_publishes(C, Topic, [<<>>]),
    ok = emqtt:disconnect(C),
    Sub = connect(<<"legacy-qos1-sub">>, Config),
    {ok, _, _} = emqtt:subscribe(Sub, Topic, qos1),
    ok = expect_nothing(),
    ok = emqtt:disconnect(Sub).

assert_retained_publish_disconnects(Config) ->
    C = connect(<<"failed-retention">>, Config),
    unlink(C),
    Ref = monitor(process, C),
    Parent = self(),
    Tag = make_ref(),
    spawn_link(fun() ->
                       Result = try emqtt:publish(C, <<"durability/failure">>, <<"new">>,
                                                 [{qos, 1}, {retain, true}])
                                catch Class:Reason -> {Class, Reason}
                                end,
                       Parent ! {Tag, Result}
               end),
    receive
        {Tag, {ok, Ack}} -> ct:fail({acknowledged_failed_retention, Ack});
        {'DOWN', Ref, process, C, _} -> ok
    after 10000 -> ct:fail(publisher_not_disconnected)
    end,
    receive
        {Tag, {ok, Ack2}} -> ct:fail({acknowledged_failed_retention, Ack2});
        {Tag, _Failure} -> ok
    after 1000 -> ok
    end,
    demonitor(Ref, [flush]),
    Retainer = rabbit_ct_broker_helpers:rpc(Config, rabbit_mqtt_retainer_sup,
                                           start_child_for_vhost, [<<"/">>]),
    ?assert(rabbit_ct_broker_helpers:rpc(Config, erlang, is_process_alive, [Retainer])).
