%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_prometheus_http_SUITE).

-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_mgmt_test.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").

-compile([export_all, nowarn_export_all]).

-import(rabbit_ct_helpers, [eventually/1]).
-import(rabbit_ct_broker_helpers, [rpc/4]).

all() ->
    [
        {group, default_config},
        {group, config_path},
        {group, global_labels},
        {group, aggregated_metrics},
        {group, per_object_metrics},
        {group, per_object_endpoint_metrics},
        {group, commercial},
        {group, detailed_metrics},
        {group, special_chars},
        {group, authentication},
        {group, memory_breakdown_endpoint_metrics}
    ].

groups() ->
    [
        {default_config, [], generic_tests()},
        {config_path, [], generic_tests()},
        {global_labels, [], generic_tests()},
        {aggregated_metrics, [], [
            aggregated_metrics_test,
            aggregated_endpoint_no_duplicate_raft_type_lines,
            specific_erlang_metrics_present_test,
            global_metrics_present_test,
            global_metrics_single_metric_family_test,
            message_size_metrics_present
        ]},
        {per_object_metrics, [], [
            globally_configure_per_object_metrics_test,
            specific_erlang_metrics_present_test,
            global_metrics_present_test,
            global_metrics_single_metric_family_test,
            message_size_metrics_present
        ]},
        {per_object_endpoint_metrics, [], [
            endpoint_per_object_metrics,
            per_object_endpoint_no_duplicate_raft_type_lines,
            specific_erlang_metrics_present_test
        ]},
        {memory_breakdown_endpoint_metrics, [], [
            memory_breakdown_metrics_test
        ]},
        {commercial, [], [
            build_info_product_test
        ]},
        {detailed_metrics, [], [
                                     stream_pub_sub_metrics,
                                     detailed_metrics_no_families_enabled_by_default,
                                     queue_consumer_count_single_vhost_per_object_test,
                                     queue_consumer_count_all_vhosts_per_object_test,
                                     queue_coarse_metrics_per_object_test,
                                     queue_delivery_metrics_per_object_test,
                                     exchange_metrics_per_object_test,
                                     queue_exchange_metrics_per_object_test,
                                     queue_metrics_per_object_test,
                                     queue_consumer_count_and_queue_metrics_mutually_exclusive_test,
                                     aggregated_metrics_are_sums_of_per_object_metrics_test,
                                     aggregated_metrics_of_large_tables_test,
                                     vhost_status_metric,
                                     exchange_bindings_metric,
                                     exchange_names_metric,
                                     detailed_raft_metrics_test,
                                     queue_filter_coarse_metrics_test,
                                     queue_filter_consumer_count_test,
                                     queue_filter_queue_metrics_test,
                                     queue_filter_delivery_metrics_test,
                                     queue_filter_queue_exchange_metrics_test,
                                     queue_filter_raft_metrics_test,
                                     queue_filter_raft_metrics_match_limit_test,
                                     queue_filter_combined_with_vhost_test,
                                     queue_filter_multiple_patterns_rejected_test,
                                     queue_filter_empty_is_ignored_test,
                                     queue_filter_heap_limit_rejected_test,
                                     queue_filter_compile_time_test
        ]},
       {special_chars, [], [core_metrics_special_chars, exchange_metrics_special_chars]},
       {authentication, [], [basic_auth]}
    ].

generic_tests() ->
    [
     get_test,
        content_type_test,
        encoding_test,
        gzip_encoding_test,
        build_info_test,
        identity_info_test
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------
init_per_group(default_config, Config) ->
    init_per_group(default_config, Config, []);
init_per_group(config_path, Config0) ->
    PathConfig = {rabbitmq_prometheus, [{path, "/bunnieshop"}]},
    Config1 = rabbit_ct_helpers:merge_app_env(Config0, PathConfig),
    init_per_group(config_path, Config1, [{prometheus_path, "/bunnieshop"}]);
init_per_group(global_labels, Config0) ->
    GlobalLabelsConfig = {prometheus, [{global_labels, [{"foo", "bar"}]}]},
    Config1 = rabbit_ct_helpers:merge_app_env(Config0, GlobalLabelsConfig),
    init_aggregated_metrics(global_labels, Config1);
init_per_group(per_object_metrics, Config0) ->
    PathConfig = {rabbitmq_prometheus, [{return_per_object_metrics, true}]},
    Config1 = rabbit_ct_helpers:merge_app_env(Config0, PathConfig),
    init_aggregated_metrics(per_object_metrics, Config1);
init_per_group(per_object_endpoint_metrics, Config0) ->
    PathConfig = {rabbitmq_prometheus, [
        {return_per_object_metrics, false}
    ]},
    Config1 = rabbit_ct_helpers:merge_app_env(Config0, PathConfig),
    init_aggregated_metrics(per_object_endpoint_metrics, Config1);
init_per_group(detailed_metrics, Config0) ->
    StatsEnv = {rabbit, [{collect_statistics, coarse}, {collect_statistics_interval, 100}]},

    Config1 = init_per_group(detailed_metrics, rabbit_ct_helpers:merge_app_env(Config0, StatsEnv), []),

    rabbit_ct_broker_helpers:add_vhost(Config1, 0, <<"vhost-1">>, <<"guest">>),
    rabbit_ct_broker_helpers:set_full_permissions(Config1, <<"vhost-1">>),
    VHost1Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config1, 0, <<"vhost-1">>),
    {ok, VHost1Ch} = amqp_connection:open_channel(VHost1Conn),

    rabbit_ct_broker_helpers:add_vhost(Config1, 0, <<"vhost-2">>, <<"guest">>),
    rabbit_ct_broker_helpers:set_full_permissions(Config1, <<"vhost-2">>),
    VHost2Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config1, 0, <<"vhost-2">>),
    {ok, VHost2Ch} = amqp_connection:open_channel(VHost2Conn),

    DefaultCh = rabbit_ct_client_helpers:open_channel(Config1),

    [
     (fun () ->
              QPart = case VHost of
                          <<"/">> -> <<"default">>;
                          _ -> VHost
                      end,
              QName = << QPart/binary, "-", Q/binary>>,
              #'queue.declare_ok'{} = amqp_channel:call(Ch,
                                                        #'queue.declare'{queue = QName,
                                                                         durable = true

                                                                        }),
              lists:foreach( fun (_) ->
                                     amqp_channel:cast(Ch,
                                                       #'basic.publish'{routing_key = QName},
                                                       #amqp_msg{payload = <<"msg">>})
                             end, lists:seq(1, MsgNum) ),
              ExDirect = <<QName/binary, "-direct-exchange">>,
              #'exchange.declare_ok'{} = amqp_channel:call(Ch, #'exchange.declare'{exchange = ExDirect}),
              ExTopic = <<QName/binary, "-topic-exchange">>,
              #'exchange.declare_ok'{} = amqp_channel:call(Ch, #'exchange.declare'{exchange = ExTopic, type = <<"topic">>}),
              #'queue.bind_ok'{} = amqp_channel:call(Ch, #'queue.bind'{queue = QName, exchange = ExDirect, routing_key = QName}),
              lists:foreach( fun (Idx) ->
                                     #'queue.bind_ok'{} = amqp_channel:call(Ch, #'queue.bind'{queue = QName, exchange = ExTopic, routing_key = integer_to_binary(Idx)})
                             end, lists:seq(1, MsgNum) )
      end)()
     || {VHost, Ch, MsgNum} <- [{<<"/">>, DefaultCh, 3}, {<<"vhost-1">>, VHost1Ch, 7}, {<<"vhost-2">>, VHost2Ch, 11}],
        Q <- [ <<"queue-with-messages">>, <<"queue-with-consumer">> ]
    ],

    amqp_channel:call(DefaultCh,
                      #'queue.declare'{queue = <<"a_quorum_queue">>,
                                       durable = true,
                                       arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]
                                      }),

    DefaultConsumer = sleeping_consumer(),
    #'basic.consume_ok'{consumer_tag = DefaultCTag} =
        amqp_channel:subscribe(DefaultCh, #'basic.consume'{queue = <<"default-queue-with-consumer">>}, DefaultConsumer),

    VHost1Consumer = sleeping_consumer(),
    #'basic.consume_ok'{consumer_tag = VHost1CTag} =
        amqp_channel:subscribe(VHost1Ch, #'basic.consume'{queue = <<"vhost-1-queue-with-consumer">>}, VHost1Consumer),

    VHost2Consumer = sleeping_consumer(),
    #'basic.consume_ok'{consumer_tag = VHost2CTag} =
        amqp_channel:subscribe(VHost2Ch, #'basic.consume'{queue = <<"vhost-2-queue-with-consumer">>}, VHost2Consumer),

    rabbit_ct_helpers:await_condition(fun() ->
        length(rabbit_ct_broker_helpers:rpc(Config1, 0, ets, tab2list, [consumer_stats])) >= 3
    end, 30_000),

    Config1 ++ [ {default_consumer_pid, DefaultConsumer}
               , {default_consumer_ctag, DefaultCTag}
               , {default_channel, DefaultCh}
               , {vhost1_consumer_pid, VHost1Consumer}
               , {vhost1_consumer_ctag, VHost1CTag}
               , {vhost1_channel, VHost1Ch}
               , {vhost1_conn, VHost1Conn}
               , {vhost2_consumer_pid, VHost2Consumer}
               , {vhost2_consumer_ctag, VHost2CTag}
               , {vhost2_channel, VHost2Ch}
               , {vhost2_conn, VHost2Conn}
               ];
init_per_group(aggregated_metrics, Config0) ->
    init_aggregated_metrics(aggregated_metrics, Config0);
init_per_group(commercial, Config0) ->
    ProductConfig = {rabbit, [{product_name, "WolfMQ"}, {product_version, "2020"}]},
    Config1 = rabbit_ct_helpers:merge_app_env(Config0, ProductConfig),
    init_per_group(commercial, Config1, []);

init_per_group(special_chars, Config0) ->
    StatsEnv = {rabbit, [{collect_statistics, fine}, {collect_statistics_interval, 100}]},
    Config1 = init_per_group(special_chars, rabbit_ct_helpers:merge_app_env(Config0, StatsEnv), []),

    VHost = <<"vhost\"\n\\">>,
    rabbit_ct_broker_helpers:add_vhost(Config1, 0, VHost, <<"guest">>),
    rabbit_ct_broker_helpers:set_full_permissions(Config1, VHost),
    VHostConn = rabbit_ct_client_helpers:open_unmanaged_connection(Config1, 0, VHost),
    {ok, VHostCh} = amqp_connection:open_channel(VHostConn),

    %% new line characters (\r and \n) are removed from queue and
    %% exchange names during creation (unlike for vhosts)
    QName = <<"queue\"\\">>,
    #'queue.declare_ok'{} = amqp_channel:call(VHostCh,
                                              #'queue.declare'{queue = QName,
                                                               durable = true
                                                              }),
    Exchange = <<"exchange\"\\">>,
    #'exchange.declare_ok'{} = amqp_channel:call(VHostCh, #'exchange.declare'{exchange = Exchange}),
    #'queue.bind_ok'{} = amqp_channel:call(VHostCh, #'queue.bind'{queue = QName, exchange = Exchange, routing_key = QName}),

    amqp_channel:call(VHostCh,
                      #'basic.publish'{exchange = Exchange, routing_key = QName},
                      #amqp_msg{payload = <<"msg">>}),

    Config2 = [{vhost_name, VHost},
               {queue_name, QName},
               {exchange_name, Exchange},
               {connection, VHostConn},
               {channel, VHostCh}
               |Config1],
    Config2;

init_per_group(authentication, Config) ->
    Config1 = rabbit_ct_helpers:merge_app_env(
                Config, {rabbitmq_prometheus, [{authentication, [{enabled, true}]}]}),
    init_per_group(authentication, Config1, []);
init_per_group(memory_breakdown_endpoint_metrics, Config) ->
    init_per_group(memory_breakdown_endpoint_metrics, Config, []).

%% Common setup for groups that need aggregated metrics with a quorum queue.
%% Each group gets its own node (via Group suffix) to avoid cascade failures.
init_aggregated_metrics(Group, Config0) ->
    Config1 = rabbit_ct_helpers:merge_app_env(
        Config0,
        [{rabbit, [{collect_statistics, coarse}, {collect_statistics_interval, 100}]}]
    ),
    Config2 = init_per_group(Group, Config1, []),

    A = rabbit_ct_broker_helpers:get_node_config(Config2, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config2, A),

    Q = <<"prometheus_test_queue">>,
    amqp_channel:call(Ch,
                      #'queue.declare'{queue = Q,
                                       durable = true,
                                       arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]
                                      }),
    amqp_channel:cast(Ch,
                      #'basic.publish'{routing_key = Q},
                      #amqp_msg{payload = <<"msg">>}),
    ?awaitMatch({#'basic.get_ok'{}, #amqp_msg{}},
                amqp_channel:call(Ch, #'basic.get'{queue = Q}),
                10_000),
    ConsumerPid = sleeping_consumer(),
    #'basic.consume_ok'{consumer_tag = CTag} =
      amqp_channel:subscribe(Ch, #'basic.consume'{queue = Q}, ConsumerPid),
    %% Probe /metrics/per-object: aggregated /metrics emits a zero value even
    %% when queue_metrics is empty, so it is not a reliable readiness signal.
    rabbit_ct_helpers:eventually({?LINE, fun() ->
        {_Headers, Body} = http_get(Config2, "/metrics/per-object", [], 200),
        ?assertEqual(match, re:run(Body, "^rabbitmq_queue_messages_ready{",
                                   [{capture, none}, multiline]))
    end}, 200, 300),

    Config2 ++ [{channel_pid, Ch}, {queue_name, Q}, {consumer_tag, CTag}, {consumer_pid, ConsumerPid}].


init_per_group(Group, Config0, Extra) ->
    rabbit_ct_helpers:log_environment(),
    inets:start(),
    NodeConf = [{rmq_nodename_suffix, Group}] ++ Extra,
    Config1 = rabbit_ct_helpers:set_config(Config0, NodeConf),
    rabbit_ct_helpers:run_setup_steps(Config1, rabbit_ct_broker_helpers:setup_steps()
                                      ++ rabbit_ct_client_helpers:setup_steps()).

end_per_group(Group, Config) when Group =:= aggregated_metrics;
                                  Group =:= global_labels;
                                  Group =:= per_object_metrics;
                                  Group =:= per_object_endpoint_metrics ->
    case ?config(channel_pid, Config) of
        undefined ->
            ok;
        Ch ->
            CTag = ?config(consumer_tag, Config),
            amqp_channel:call(Ch, #'basic.cancel'{consumer_tag = CTag}),
            ?config(consumer_pid, Config) ! stop,
            amqp_channel:call(Ch, #'queue.delete'{queue = ?config(queue_name, Config)}),
            rabbit_ct_client_helpers:close_channel(Ch)
    end,
    end_per_group_(Config);

end_per_group(detailed_metrics, Config) ->
    DefaultCh = ?config(default_channel, Config),
    amqp_channel:call(DefaultCh, #'basic.cancel'{consumer_tag = ?config(default_consumer_ctag, Config)}),
    ?config(default_consumer_pid, Config) ! stop,
    rabbit_ct_client_helpers:close_channel(DefaultCh),

    VHost1Ch = ?config(vhost1_channel, Config),
    amqp_channel:call(VHost1Ch, #'basic.cancel'{consumer_tag = ?config(vhost1_consumer_ctag, Config)}),
    ?config(vhost1_consumer_pid, Config) ! stop,
    amqp_channel:close(VHost1Ch),
    amqp_connection:close(?config(vhost1_conn, Config)),

    VHost2Ch = ?config(vhost2_channel, Config),
    amqp_channel:call(VHost2Ch, #'basic.cancel'{consumer_tag = ?config(vhost2_consumer_ctag, Config)}),
    ?config(vhost2_consumer_pid, Config) ! stop,
    amqp_channel:close(VHost2Ch),
    amqp_connection:close(?config(vhost2_conn, Config)),

    %% Delete queues?
    end_per_group_(Config);
end_per_group(special_chars, Config) ->
    amqp_channel:close(?config(channel, Config)),
    amqp_connection:close(?config(connection, Config)),
    %% Delete queues?
    end_per_group_(Config);
end_per_group(authentication, Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, unset_env,
                                      [rabbitmq_prometheus, authentication]),
    end_per_group_(Config);
end_per_group(_, Config) ->
    end_per_group_(Config).

end_per_group_(Config) ->
    inets:stop(),
    rabbit_ct_helpers:run_teardown_steps(Config, rabbit_ct_client_helpers:teardown_steps()
                                         ++ rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% a no-op consumer
sleeping_consumer_loop() ->
  receive
    stop -> ok;
    #'basic.consume_ok'{}          -> sleeping_consumer_loop();
    #'basic.cancel'{}              -> sleeping_consumer_loop();
    {#'basic.deliver'{}, _Payload} -> sleeping_consumer_loop()
  end.

sleeping_consumer() ->
  spawn(fun() ->
    sleeping_consumer_loop()
  end).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

get_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    %% Check that the body looks like a valid response
    ?assertEqual(match, re:run(Body, "TYPE", [{capture, none}])),
    Port = rabbit_mgmt_test_util:config_port(Config, tcp_port_prometheus),
    URI = lists:flatten(io_lib:format("http://localhost:~tp/metricsooops", [Port])),
    {ok, {{_, CodeAct, _}, _, _}} = httpc:request(get, {URI, []}, ?HTTPC_OPTS, []),
    ?assertMatch(404, CodeAct).

content_type_test(Config) ->
    {Headers, Body} = http_get_with_pal(Config, [{"accept", "text/plain"}], 200),
    ?assertEqual(match, re:run(proplists:get_value("content-type", Headers),
                               "text/plain", [{capture, none}])),
    %% Check that the body looks like a valid response
    ?assertEqual(match, re:run(Body, "^# TYPE", [{capture, none}, multiline])),

    http_get_with_pal(Config, [{"accept", "text/plain, text/html"}], 200),
    http_get_with_pal(Config, [{"accept", "*/*"}], 200),
    http_get_with_pal(Config, [{"accept", "text/xdvi"}], 406),
    http_get_with_pal(Config, [{"accept", "application/vnd.google.protobuf"}], 406).

encoding_test(Config) ->
    {Headers, Body} = http_get(Config, [{"accept-encoding", "deflate"}], 200),
    ?assertMatch(undefined, proplists:get_value("content-encoding", Headers)),
    ?assertEqual(match, re:run(Body, "^# TYPE", [{capture, none}, multiline])).

gzip_encoding_test(Config) ->
    {Headers, Body} = http_get(Config, [{"accept-encoding", "gzip"}], 200),
    ?assertMatch("gzip", proplists:get_value("content-encoding", Headers)),
    %% If the body is not gzip, zlib:gunzip will crash
    ?assertEqual(match, re:run(zlib:gunzip(Body), "^# TYPE", [{capture, none}, multiline])).

aggregated_metrics_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    ?assertEqual(match, re:run(Body, "^# TYPE", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^# HELP", [{capture, none}, multiline])),
    ?assertEqual(nomatch, re:run(Body, ?config(queue_name, Config), [{capture, none}])),
    %% Check the first metric value from each ETS table owned by rabbitmq_metrics
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_consumers ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_messages_published_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_exchange_messages_published_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_process_reductions_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_get_ack_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_get_ack_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_connections_opened_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_connection_incoming_bytes_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_connection_incoming_packets_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_messages_published_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_exchange_messages_published_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_process_open_fds ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_process_max_fds ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_io_read_ops_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_messages_ready ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_consumers ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "TYPE rabbitmq_auth_attempts_total", [{capture, none}, multiline])),
    ?assertEqual(nomatch, re:run(Body, "TYPE rabbitmq_auth_attempts_detailed_total", [{capture, none}, multiline])),
    %% Check the first metric value in each ETS table that requires converting
    ?assertEqual(match, re:run(Body, "^rabbitmq_erlang_uptime_seconds ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_io_read_time_seconds_total ", [{capture, none}, multiline])),
    %% Check the first TOTALS metric value
    ?assertEqual(match, re:run(Body, "^rabbitmq_connections ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_commit_latency_seconds", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_max_commit_latency_seconds", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_bytes_written.*ra_log_segment_writer", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_bytes_written.*ra_log_wal", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_entries{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_mem_tables{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_segments{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_wal_files{", [{capture, none}, multiline])),
    %% The write-ahead log and segment writer counters must be exposed for the
    %% quorum_queues Ra system, not only for coordination (Khepri). Without
    %% these rows there is no way to observe quorum-queue WAL write, batch
    %% (fsync) or bytes-written activity from the Prometheus endpoint.
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_bytes_written.*ra_system=\"quorum_queues\"", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_writes.*ra_system=\"quorum_queues\"", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_batches.*ra_system=\"quorum_queues\"", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_wal_files.*ra_system=\"quorum_queues\"", [{capture, none}, multiline])),
    %% The WAL size gauges make the fill state observable. wal_files above only
    %% increments after a roll, so it reports the fsync spike after the fact.
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_current_file_size.*ra_system=\"quorum_queues\"", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_max_file_size.*ra_system=\"quorum_queues\"", [{capture, none}, multiline])).

%% Verify that the aggregated endpoint does not emit duplicate TYPE
%% lines for Raft metrics that belong to different Ra systems.
%%
%% See https://github.com/rabbitmq/rabbitmq-server/issues/15600.
aggregated_endpoint_no_duplicate_raft_type_lines(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    assert_no_duplicate_type_lines(Body,
                                   ["rabbitmq_raft_commit_latency_seconds",
                                    "rabbitmq_raft_max_commit_latency_seconds",
                                    "rabbitmq_raft_max_num_segments",
                                    "rabbitmq_raft_bytes_written",
                                    "rabbitmq_raft_batches",
                                    "rabbitmq_raft_writes",
                                    "rabbitmq_raft_entries",
                                    "rabbitmq_raft_mem_tables",
                                    "rabbitmq_raft_segments",
                                    "rabbitmq_raft_wal_files",
                                    "rabbitmq_raft_current_file_size",
                                    "rabbitmq_raft_max_file_size"]).

endpoint_per_object_metrics(Config) ->
    per_object_metrics_test(Config, "/metrics/per-object").

%% Verify that the per-object endpoint does not emit duplicate TYPE
%% lines for Raft metrics that belong to different Ra systems.
%%
%% See https://github.com/rabbitmq/rabbitmq-server/issues/15600.
per_object_endpoint_no_duplicate_raft_type_lines(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, "/metrics/per-object", [], 200),
    assert_no_duplicate_type_lines(Body,
                                   ["rabbitmq_raft_term",
                                    "rabbitmq_raft_snapshot_index",
                                    "rabbitmq_raft_last_applied",
                                    "rabbitmq_raft_commit_index",
                                    "rabbitmq_raft_last_written_index",
                                    "rabbitmq_raft_commit_latency_seconds",
                                    "rabbitmq_raft_num_segments"]).

globally_configure_per_object_metrics_test(Config) ->
    per_object_metrics_test(Config, "/metrics").

per_object_metrics_test(Config, Path) ->
    {_Headers, Body} = http_get_with_pal(Config, Path, [], 200),
    ?assertEqual(match, re:run(Body, "^# TYPE", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^# HELP", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, ?config(queue_name, Config), [{capture, none}])),
    %% Check the first metric value from each ETS table owned by rabbitmq_metrics
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_consumers{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_messages_published_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_exchange_messages_published_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_process_reductions_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_channel_get_ack_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_get_ack_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_connections_opened_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_connection_incoming_bytes_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_connection_incoming_packets_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_messages_published_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_exchange_messages_published_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_process_open_fds ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_process_max_fds ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_io_read_ops_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_term{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_messages_ready{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_queue_consumers{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "TYPE rabbitmq_auth_attempts_total", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "TYPE rabbitmq_auth_attempts_detailed_total", [{capture, none}, multiline])),
    %% Check the first metric value in each ETS table that requires converting
    ?assertEqual(match, re:run(Body, "^rabbitmq_erlang_uptime_seconds ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_io_read_time_seconds_total ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_commit_latency_seconds{", [{capture, none}, multiline])),
    %% Check the first TOTALS metric value
    ?assertEqual(match, re:run(Body, "^rabbitmq_connections ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_raft_num_segments{", [{capture, none}, multiline])).

memory_breakdown_metrics_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, "/metrics/memory-breakdown", [], 200),
    ?assertEqual(match, re:run(Body, "^rabbitmq_memory_quorum_queue_erlang_process_bytes ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_memory_classic_queue_erlang_process_bytes ", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_memory_binary_heap_bytes ", [{capture, none}, multiline])).

build_info_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    ?assertEqual(match, re:run(Body, "^# TYPE rabbitmq_build_info gauge$", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_build_info{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "rabbitmq_version=\"", [{capture, none}])),
    ?assertEqual(match, re:run(Body, "prometheus_plugin_version=\"", [{capture, none}])),
    ?assertEqual(match, re:run(Body, "prometheus_client_version=\"", [{capture, none}])),
    ?assertEqual(match, re:run(Body, "erlang_version=\"", [{capture, none}])).

build_info_product_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    ?assertEqual(match, re:run(Body, "product_name=\"WolfMQ\"", [{capture, none}])),
    ?assertEqual(match, re:run(Body, "product_version=\"2020\"", [{capture, none}])),
    %% Check that RabbitMQ version is still displayed
    ?assertEqual(match, re:run(Body, "rabbitmq_version=\"", [{capture, none}])).

identity_info_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    ?assertEqual(match, re:run(Body, "^# TYPE rabbitmq_identity_info gauge$", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_identity_info{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "rabbitmq_node=", [{capture, none}])),
    ?assertEqual(match, re:run(Body, "rabbitmq_cluster=", [{capture, none}])),
    ?assertEqual(match, re:run(Body, "rabbitmq_cluster_permanent_id=", [{capture, none}])).

specific_erlang_metrics_present_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    ?assertEqual(match, re:run(Body, "^erlang_vm_dirty_io_schedulers ", [{capture, none}, multiline])).

global_metrics_present_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_received_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_received_confirm_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_routed_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_unroutable_dropped_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_unroutable_returned_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_confirmed_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_delivered_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_delivered_consume_manual_ack_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_delivered_consume_auto_ack_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_delivered_get_manual_ack_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_delivered_get_auto_ack_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_get_empty_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_redelivered_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_messages_acknowledged_total{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_publishers{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_consumers{", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_transactions_declared_total{protocol=\"amqp10\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_transactions_committed_total{protocol=\"amqp10\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_transactions_rolled_back_total{protocol=\"amqp10\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_global_transactions_failed_total{protocol=\"amqp10\"}", [{capture, none}, multiline])),
    ?assertEqual(nomatch, re:run(Body, "^rabbitmq_global_transactions_declared_total{protocol=\"amqp091\"}", [{capture, none}, multiline])).

message_size_metrics_present(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),

    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"100\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"1000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"10000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"100000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"1000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"10000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"10000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"50000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"100000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp091\",le=\"\\+Inf\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_count{protocol=\"amqp091\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_sum{protocol=\"amqp091\"}", [{capture, none}, multiline])),

    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"100\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"1000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"10000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"100000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"1000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"10000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"10000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"50000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"100000000\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_bucket{protocol=\"amqp10\",le=\"\\+Inf\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_count{protocol=\"amqp10\"}", [{capture, none}, multiline])),
    ?assertEqual(match, re:run(Body, "^rabbitmq_message_size_bytes_sum{protocol=\"amqp10\"}", [{capture, none}, multiline])).

global_metrics_single_metric_family_test(Config) ->
    {_Headers, Body} = http_get_with_pal(Config, [], 200),
    {match, MetricFamilyMatches} = re:run(Body, "TYPE rabbitmq_global_messages_acknowledged_total", [global]),
    ?assertEqual(1, length(MetricFamilyMatches)).

queue_consumer_count_single_vhost_per_object_test(Config) ->
    {_, Body} = http_get_with_pal(Config, "/metrics/detailed?vhost=vhost-1&family=queue_consumer_count&per-object=1", [], 200),

    %% There should be exactly 2 metrics returned (2 queues in that vhost, `queue_consumer_count` has only single metric)
    ?assertEqual(#{rabbitmq_detailed_queue_consumers =>
                   #{#{queue => "vhost-1-queue-with-consumer",vhost => "vhost-1"} => [1],
                     #{queue => "vhost-1-queue-with-messages",vhost => "vhost-1"} => [0]},
                   rabbitmq_detailed_queue_info =>
                   #{#{queue => "vhost-1-queue-with-consumer",
                       vhost => "vhost-1",
                       queue_type => "rabbit_classic_queue",
                       membership => "leader"} => [1],
                     #{queue => "vhost-1-queue-with-messages",
                       vhost => "vhost-1",
                       queue_type => "rabbit_classic_queue",
                       membership => "leader"} => [1]}
                  },
                 parse_response(Body)),
    ok.

queue_consumer_count_all_vhosts_per_object_test(Config) ->
    Expected = #{rabbitmq_detailed_queue_consumers =>
                 #{#{queue => "vhost-1-queue-with-consumer",vhost => "vhost-1"} => [1],
                   #{queue => "vhost-1-queue-with-messages",vhost => "vhost-1"} => [0],
                   #{queue => "vhost-2-queue-with-consumer",vhost => "vhost-2"} => [1],
                   #{queue => "vhost-2-queue-with-messages",vhost => "vhost-2"} => [0],
                   #{queue => "default-queue-with-consumer",vhost => "/"} => [1],
                   #{queue => "default-queue-with-messages",vhost => "/"} => [0],
                   #{queue => "a_quorum_queue",vhost => "/"} => [0]},

                 rabbitmq_detailed_queue_info =>
                 #{#{queue => "default-queue-with-consumer",
                     vhost => "/",
                     queue_type => "rabbit_classic_queue",
                     membership => "leader"} => [1],
                   #{queue => "default-queue-with-messages",
                     vhost => "/",
                     queue_type => "rabbit_classic_queue",
                     membership => "leader"} => [1],
                   #{queue => "vhost-1-queue-with-consumer",
                     vhost => "vhost-1",
                     queue_type => "rabbit_classic_queue",
                     membership => "leader"} => [1],
                   #{queue => "vhost-1-queue-with-messages",
                     vhost => "vhost-1",
                     queue_type => "rabbit_classic_queue",
                     membership => "leader"} => [1],
                   #{queue => "vhost-2-queue-with-consumer",
                     vhost => "vhost-2",
                     queue_type => "rabbit_classic_queue",
                     membership => "leader"} => [1],
                   #{queue => "vhost-2-queue-with-messages",
                     vhost => "vhost-2",
                     queue_type => "rabbit_classic_queue",
                     membership => "leader"} => [1],
                   #{membership => "leader",
                     queue => "a_quorum_queue",vhost => "/",
                     queue_type => "rabbit_quorum_queue"} => [1]}
                },

    %% No vhost given, all should be returned
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=queue_consumer_count&per-object=1", [], 200),
    ?assertEqual(Expected, parse_response(Body1)),

    %% Both vhosts are listed explicitly
    {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?vhost=vhost-1&vhost=vhost-2&vhost=%2f&family=queue_consumer_count&per-object=1", [], 200),
    ?assertEqual(Expected, parse_response(Body2)),
    ok.

queue_coarse_metrics_per_object_test(Config) ->
    Expected1 =  #{#{queue => "vhost-1-queue-with-consumer", vhost => "vhost-1"} => [7],
                   #{queue => "vhost-1-queue-with-messages", vhost => "vhost-1"} => [7]},
    Expected2 =  #{#{queue => "vhost-2-queue-with-consumer", vhost => "vhost-2"} => [11],
                   #{queue => "vhost-2-queue-with-messages", vhost => "vhost-2"} => [11]},
    ExpectedD =  #{#{queue => "default-queue-with-consumer", vhost => "/"} => [3],
                   #{queue => "default-queue-with-messages", vhost => "/"} => [3],
                   #{queue => "a_quorum_queue",vhost => "/"} => [0]},

    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?vhost=vhost-1&family=queue_coarse_metrics", [], 200),
    ?assertEqual(Expected1,
                 map_get(rabbitmq_detailed_queue_messages, parse_response(Body1))),

    {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?family=queue_coarse_metrics", [], 200),
    ?assertEqual(lists:foldl(fun maps:merge/2, #{}, [Expected1, Expected2, ExpectedD]),
                 map_get(rabbitmq_detailed_queue_messages, parse_response(Body2))),

    {_, Body3} = http_get_with_pal(Config, "/metrics/detailed?vhost=vhost-1&vhost=vhost-2&family=queue_coarse_metrics", [], 200),
    ?assertEqual(lists:foldl(fun maps:merge/2, #{}, [Expected1, Expected2]),
                 map_get(rabbitmq_detailed_queue_messages, parse_response(Body3))),
    ok.

queue_delivery_metrics_per_object_test(Config) ->
    Expected1 = #{#{queue => "vhost-1-queue-with-consumer", vhost => "vhost-1"} => [7]},

    {_, Body1} = http_get_with_pal(Config,
                                   "/metrics/detailed?vhost=vhost-1&family=queue_delivery_metrics",
                                   [], 200),
    ?assertEqual(
        Expected1,
        map_get(
            rabbitmq_detailed_queue_messages_delivered_ack_total,
            parse_response(Body1))),

    {_, Body2} = http_get_with_pal(Config,
                                   "/metrics/detailed?vhost=vhost-2&family=queue_delivery_metrics",
                                   [], 200),
    Expected2 = #{#{queue => "vhost-2-queue-with-consumer", vhost => "vhost-2"} => [11]},

    ?assertEqual(
        Expected2,
        map_get(
            rabbitmq_detailed_queue_messages_delivered_ack_total,
            parse_response(Body2))),
    ok.

exchange_metrics_per_object_test(Config) ->
    Expected1 = #{#{exchange => "", vhost => "vhost-1"} => [14]},

    {_, Body} = http_get_with_pal(Config,
                                   "/metrics/detailed?vhost=vhost-1&family=exchange_metrics",
                                   [], 200),
    ?assertEqual(
        Expected1,
        map_get(
            rabbitmq_detailed_exchange_messages_published_total,
            parse_response(Body))),
    ok.

queue_exchange_metrics_per_object_test(Config) ->
    Expected1 = #{
        #{
            queue => "vhost-1-queue-with-messages",
            vhost => "vhost-1",
            exchange => ""
        } => [7],
        #{
            exchange => "",
            queue => "vhost-1-queue-with-consumer",
            vhost => "vhost-1"
        } => [7]
    },

    {_, Body1} = http_get_with_pal(Config,
                                   "/metrics/detailed?vhost=vhost-1&family=queue_exchange_metrics",
                                   [], 200),
    ?assertEqual(
        Expected1,
        map_get(
            rabbitmq_detailed_queue_exchange_messages_published_total,
            parse_response(Body1))),


    {_, Body2} = http_get_with_pal(Config,
                                   "/metrics/detailed?vhost=vhost-2&family=queue_exchange_metrics",
                                   [], 200),


    Expected2 = #{
        #{
            queue => "vhost-2-queue-with-messages",
            vhost => "vhost-2",
            exchange => ""
        } => [11],
        #{
            exchange => "",
            queue => "vhost-2-queue-with-consumer",
            vhost => "vhost-2"
        } => [11]
    },

    ?assertEqual(
        Expected2,
        map_get(
            rabbitmq_detailed_queue_exchange_messages_published_total,
            parse_response(Body2))),

    ok.

queue_metrics_per_object_test(Config) ->
    Expected1 =  #{#{queue => "vhost-1-queue-with-consumer", vhost => "vhost-1"} => [7],
                   #{queue => "vhost-1-queue-with-messages", vhost => "vhost-1"} => [1]},
    Expected2 =  #{#{queue => "vhost-2-queue-with-consumer", vhost => "vhost-2"} => [11],
                   #{queue => "vhost-2-queue-with-messages", vhost => "vhost-2"} => [1]},
    ExpectedD =  #{#{queue => "default-queue-with-consumer", vhost => "/"} => [3],
                   #{queue => "default-queue-with-messages", vhost => "/"} => [1],
                   #{queue => "a_quorum_queue",vhost => "/"} => [0]},
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?vhost=vhost-1&family=queue_metrics", [], 200),
    ?assertEqual(Expected1,
                 map_get(rabbitmq_detailed_queue_messages_ram, parse_response(Body1))),

    {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?family=queue_metrics", [], 200),
    ?assertEqual(lists:foldl(fun maps:merge/2, #{}, [Expected1, Expected2, ExpectedD]),
                 map_get(rabbitmq_detailed_queue_messages_ram, parse_response(Body2))),

    {_, Body3} = http_get_with_pal(Config, "/metrics/detailed?vhost=vhost-1&vhost=vhost-2&family=queue_metrics", [], 200),
    ?assertEqual(lists:foldl(fun maps:merge/2, #{}, [Expected1, Expected2]),
                 map_get(rabbitmq_detailed_queue_messages_ram, parse_response(Body3))),
    ok.

queue_consumer_count_and_queue_metrics_mutually_exclusive_test(Config) ->
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?vhost=vhost-1&family=queue_consumer_count&family=queue_metrics", [], 200),
    ?assertEqual(#{#{queue => "vhost-1-queue-with-consumer", vhost => "vhost-1"} => [1],
                   #{queue => "vhost-1-queue-with-messages", vhost => "vhost-1"} => [0]},
                 map_get(rabbitmq_detailed_queue_consumers, parse_response(Body1))),

    ok.

aggregated_metrics_are_sums_of_per_object_metrics_test(Config) ->
    Metrics = [{"queue_coarse_metrics", "queue_messages"},
               {"queue_coarse_metrics", "queue_messages_ready"},
               {"queue_delivery_metrics", "queue_messages_delivered_ack_total"},
               {"queue_exchange_metrics", "queue_exchange_messages_published_total"},
               {"exchange_metrics", "exchange_messages_published_total"},
               {"channel_exchange_metrics", "channel_messages_published_total"},
               {"channel_queue_exchange_metrics", "queue_messages_published_total"},
               {"channel_queue_metrics", "channel_messages_delivered_ack_total"}],
    Query = lists:join("&", ["family=" ++ F || F <- lists:usort([F || {F, _} <- Metrics])]),
    {_, AggregatedBody} = http_get_with_pal(Config, "/metrics", [], 200),
    {_, PerObjectBody} = http_get_with_pal(Config, "/metrics/detailed?" ++ lists:append(Query),
                                           [], 200),
    Aggregated = parse_response(AggregatedBody),
    PerObject = parse_response(PerObjectBody),
    [begin
         #{undefined := [Total]} = map_get(list_to_atom("rabbitmq_" ++ Name), Aggregated),
         Values = lists:append(maps:values(map_get(list_to_atom("rabbitmq_detailed_" ++ Name),
                                                   PerObject))),
         ?assert(Total > 0),
         ?assertEqual({Name, lists:sum(Values)}, {Name, Total})
     end || {_, Name} <- Metrics],
    ok.

aggregated_metrics_of_large_tables_test(Config) ->
    Ready = fun() ->
                    {_, Body} = http_get_with_pal(Config, "/metrics", [], 200),
                    #{undefined := [V]} = map_get(rabbitmq_queue_messages_ready,
                                                  parse_response(Body)),
                    V
            end,
    VHost = <<"large-tables">>,
    %% Well above the number of rows that are summed at once.
    Rows = [{rabbit_misc:r(VHost, queue, integer_to_binary(N)), 1, 0, 1, 0}
            || N <- lists:seq(1, 2_500)],
    %% The core metrics GC deletes the rows of queues that do not exist.
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, sys, suspend, [rabbit_core_metrics_gc]),
    try
        Before = Ready(),
        true = rabbit_ct_broker_helpers:rpc(Config, 0, ets, insert,
                                            [queue_coarse_metrics, Rows]),
        ?assertEqual(Before + length(Rows), Ready())
    after
        rabbit_ct_broker_helpers:rpc(
          Config, 0, ets, select_delete,
          [queue_coarse_metrics,
           [{{#resource{virtual_host = VHost, _ = '_'}, '_', '_', '_', '_'}, [], [true]}]]),
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, sys, resume, [rabbit_core_metrics_gc])
    end.

detailed_metrics_no_families_enabled_by_default(Config) ->
    {_, Body} = http_get_with_pal(Config, "/metrics/detailed", [], 200),
    ?assertEqual(#{}, parse_response(Body)),
    ok.

vhost_status_metric(Config) ->
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=vhost_status", [], 200),
    Expected = #{rabbitmq_cluster_vhost_status =>
                     #{#{vhost => "vhost-1"} => [1],
                       #{vhost => "vhost-2"} => [1],
                       #{vhost => "/"} => [1]}},
    ?assertEqual(Expected, parse_response(Body1)),
    ok.

exchange_bindings_metric(Config) ->
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=exchange_bindings", [], 200),

    Bindings = map_get(rabbitmq_cluster_exchange_bindings, parse_response(Body1)),
    ?assertEqual([11], map_get(#{vhost=>"vhost-2",exchange=>"vhost-2-queue-with-messages-topic-exchange",type=>"topic"}, Bindings)),
    ?assertEqual([1],  map_get(#{vhost=>"vhost-2",exchange=>"vhost-2-queue-with-messages-direct-exchange",type=>"direct"}, Bindings)),
    ok.

exchange_names_metric(Config) ->
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=exchange_names", [], 200),

    Names = maps:filter(
              fun
                  (#{exchange := [$a, $m, $q|_]}, _) ->
                      false;
                  (_, _) ->
                      true
              end,
              map_get(rabbitmq_cluster_exchange_name, parse_response(Body1))),

    ?assertEqual(#{ #{vhost=>"vhost-2",exchange=>"vhost-2-queue-with-messages-topic-exchange",type=>"topic"} => [1],
                    #{vhost=>"vhost-2",exchange=>"vhost-2-queue-with-messages-direct-exchange",type=>"direct"} => [1],
                    #{vhost=>"vhost-1",exchange=>"vhost-1-queue-with-messages-topic-exchange",type=>"topic"} => [1],
                    #{vhost=>"vhost-1",exchange=>"vhost-1-queue-with-messages-direct-exchange",type=>"direct"} => [1],
                    #{vhost=>"/",exchange=>"default-queue-with-messages-topic-exchange",type=>"topic"} => [1],
                    #{vhost=>"/",exchange=>"default-queue-with-messages-direct-exchange",type=>"direct"} => [1],
                    #{vhost=>"vhost-2",exchange=>"vhost-2-queue-with-consumer-topic-exchange",type=>"topic"} => [1],
                    #{vhost=>"vhost-2",exchange=>"vhost-2-queue-with-consumer-direct-exchange",type=>"direct"} => [1],
                    #{vhost=>"vhost-1",exchange=>"vhost-1-queue-with-consumer-topic-exchange",type=>"topic"} => [1],
                    #{vhost=>"vhost-1",exchange=>"vhost-1-queue-with-consumer-direct-exchange",type=>"direct"} => [1],
                    #{vhost=>"/",exchange=>"default-queue-with-consumer-topic-exchange",type=>"topic"} => [1],
                    #{vhost=>"/",exchange=>"default-queue-with-consumer-direct-exchange",type=>"direct"} => [1]
                  }, Names),
    ok.

stream_pub_sub_metrics(Config) ->
    {_, Body0} = http_get_with_pal(Config, "/metrics", [], 200),
    Metrics = parse_response(Body0),
    ct:pal("Initial metrics: ~p", [Metrics]),

    Stream1 = atom_to_list(?FUNCTION_NAME) ++ "1",
    MsgPerBatch1 = 2, %% we'll publish 2 batches
    {ok, S1, C1} = publish_via_stream_protocol(list_to_binary(Stream1),
                                                            MsgPerBatch1, Config),
    Stream2 = atom_to_list(?FUNCTION_NAME) ++ "2",
    MsgPerBatch2 = 3, %% we'll publish 2 batches
    {ok, S2, C2} = publish_via_stream_protocol(list_to_binary(Stream2),
                                                            MsgPerBatch2, Config),
    try
        %% aggregated metrics

        %% wait for the stream to emit stats
        %% (collect_statistics_interval set to 100ms in this test group)
        ?awaitMatch(#{rabbitmq_stream_consumer_max_offset_lag := #{undefined := [Lag]}} = _V when Lag > 0,
                     begin
                         {_, Body1} = http_get_with_pal(Config, "/metrics", [], 200),
                         maps:with([rabbitmq_stream_consumer_max_offset_lag],
                                   parse_response(Body1))
                     end,
                     30000),

        %% per-object metrics
        ?awaitMatch(
            {Lag1, Lag2} when Lag1 > 0 andalso Lag2 > 0,
            begin
                {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?family=stream_consumer_metrics",
                                               [], 200),
                case parse_response(Body2) of
                    #{rabbitmq_detailed_stream_consumer_max_offset_lag :=
                          #{#{vhost => "/", queue => Stream1} := [Lag1_],
                            #{vhost => "/", queue => Stream2} := [Lag2_]}} ->
                        {Lag1_, Lag2_};
                    _ ->
                        {0, 0}
                end
            end,
            30000)
    after
        dispose_stream_connection(S1, C1, list_to_binary(Stream1)),
        dispose_stream_connection(S2, C2, list_to_binary(Stream2)),
        eventually(?_assertEqual([], rpc(Config, rabbit_amqqueue, list_by_type, [stream])))
    end,
    ok.

core_metrics_special_chars(Config) ->
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=queue_coarse_metrics", [], 200),
    ?assertMatch(#{rabbitmq_detailed_queue_messages :=
                       #{#{vhost => "vhost\\\"\\n\\\\",
                           queue => "queue\\\"\\\\"} := [I]}}
                 when I == 0; I == 1,
                      parse_response(Body1)),

    {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?family=channel_exchange_metrics", [], 200),
    #{rabbitmq_detailed_channel_messages_published_total := LabelValue2} = parse_response(Body2),
    ?assertMatch([{#{channel := _,
                     vhost := "vhost\\\"\\n\\\\",
                     exchange := "exchange\\\"\\\\"}, [I]}]
                 when I == 0; I == 1,
                      maps:to_list(LabelValue2)),

    {_, Body3} = http_get_with_pal(Config, "/metrics/detailed?family=channel_queue_exchange_metrics", [], 200),
    #{rabbitmq_detailed_queue_messages_published_total := LabelValue3} = parse_response(Body3),
    ?assertMatch([{#{channel := _,
                     queue_vhost := "vhost\\\"\\n\\\\",
                     queue := "queue\\\"\\\\",
                     exchange_vhost := "vhost\\\"\\n\\\\",
                     exchange := "exchange\\\"\\\\"}, [I]}]
                 when I == 0; I == 1,
                      maps:to_list(LabelValue3)),
    ok.

exchange_metrics_special_chars(Config) ->
    Labels = #{vhost => "vhost\\\"\\n\\\\",
               exchange => "exchange\\\"\\\\",
               type => "direct"},
    lists:foreach(
      fun({Family, Metric}) ->
          {_, Body} = http_get_with_pal(Config,
              "/metrics/detailed?family=" ++ Family, [], 200),
          Values = maps:get(Metric, parse_response(Body)),
          ?assertEqual([1], maps:get(Labels, Values))
      end,
      [{"exchange_names", rabbitmq_cluster_exchange_name},
       {"exchange_bindings", rabbitmq_cluster_exchange_bindings}]).

detailed_raft_metrics_test(Config) ->
    QQMetrics = #{#{queue => "a_quorum_queue", vhost => "/"} => ["1.0"]},

    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=ra_metrics&vhost=foo", [], 200),
    ?assertEqual(undefined,
                 maps:get(rabbitmq_detailed_raft_term, parse_response(Body1), undefined)),

    {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?family=ra_metrics&vhost=/", [], 200),
    ?assertEqual(QQMetrics,
                 map_get(rabbitmq_detailed_raft_term, parse_response(Body2))),

    ok.


queue_filter_coarse_metrics_test(Config) ->
    %% Filter queues whose name contains "quorum"
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=queue_coarse_metrics&queue=quorum", [], 200),
    Parsed1 = parse_response(Body1),
    ?assertEqual(#{#{queue => "a_quorum_queue", vhost => "/"} => [0]},
                 map_get(rabbitmq_detailed_queue_messages, Parsed1)),

    %% Filter queues whose name starts with "vhost-1"
    {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?family=queue_coarse_metrics&queue=%5Evhost-1", [], 200),
    Parsed2 = parse_response(Body2),
    Expected2 = #{#{queue => "vhost-1-queue-with-consumer", vhost => "vhost-1"} => [7],
                  #{queue => "vhost-1-queue-with-messages", vhost => "vhost-1"} => [7]},
    ?assertEqual(Expected2,
                 map_get(rabbitmq_detailed_queue_messages, Parsed2)),

    %% Filter queues with a pattern that matches nothing
    {_, Body3} = http_get_with_pal(Config, "/metrics/detailed?family=queue_coarse_metrics&queue=nonexistent_pattern", [], 200),
    Parsed3 = parse_response(Body3),
    ?assertEqual(undefined,
                 maps:get(rabbitmq_detailed_queue_messages, Parsed3, undefined)),
    ok.

queue_filter_consumer_count_test(Config) ->
    {_, Body} = http_get_with_pal(Config, "/metrics/detailed?family=queue_consumer_count&queue=with-consumer", [], 200),
    Parsed = parse_response(Body),
    Expected = #{#{queue => "vhost-1-queue-with-consumer", vhost => "vhost-1"} => [1],
                 #{queue => "vhost-2-queue-with-consumer", vhost => "vhost-2"} => [1],
                 #{queue => "default-queue-with-consumer", vhost => "/"} => [1]},
    ?assertEqual(Expected,
                 map_get(rabbitmq_detailed_queue_consumers, Parsed)),

    %% queue_info should also be filtered
    QueueInfo = map_get(rabbitmq_detailed_queue_info, Parsed),
    lists:foreach(fun(#{queue := Q}) ->
                          ?assertEqual(match, re:run(Q, "with-consumer", [{capture, none}]))
                  end, maps:keys(QueueInfo)),
    ok.

queue_filter_queue_metrics_test(Config) ->
    {_, Body} = http_get_with_pal(Config, "/metrics/detailed?family=queue_metrics&queue=%5Edefault-", [], 200),
    Parsed = parse_response(Body),
    Expected = #{#{queue => "default-queue-with-consumer", vhost => "/"} => [3],
                 #{queue => "default-queue-with-messages", vhost => "/"} => [1]},
    ?assertEqual(Expected,
                 map_get(rabbitmq_detailed_queue_messages_ram, Parsed)),
    ok.

queue_filter_delivery_metrics_test(Config) ->
    {_, Body} = http_get_with_pal(Config, "/metrics/detailed?family=queue_delivery_metrics&queue=with-consumer", [], 200),
    Parsed = parse_response(Body),
    Delivered = map_get(rabbitmq_detailed_queue_messages_delivered_ack_total, Parsed),
    lists:foreach(fun(#{queue := Q}) ->
                          ?assertMatch(match, re:run(Q, "with-consumer", [{capture, none}]))
                  end, maps:keys(Delivered)),
    ok.

queue_filter_queue_exchange_metrics_test(Config) ->
    {_, Body} = http_get_with_pal(Config, "/metrics/detailed?family=queue_exchange_metrics&queue=%5Evhost-2", [], 200),
    Parsed = parse_response(Body),
    Published = map_get(rabbitmq_detailed_queue_exchange_messages_published_total, Parsed),
    lists:foreach(fun(#{queue := Q}) ->
                          ?assertEqual(match, re:run(Q, "^vhost-2", [{capture, none}]))
                  end, maps:keys(Published)),
    ok.

queue_filter_raft_metrics_test(Config) ->
    QQMetrics = #{#{queue => "a_quorum_queue", vhost => "/"} => ["1.0"]},

    %% Matching filter
    {_, Body1} = http_get_with_pal(Config, "/metrics/detailed?family=ra_metrics&queue=a_quorum", [], 200),
    ?assertEqual(QQMetrics,
                 map_get(rabbitmq_detailed_raft_term, parse_response(Body1))),

    %% Non-matching filter
    {_, Body2} = http_get_with_pal(Config, "/metrics/detailed?family=ra_metrics&queue=nonexistent", [], 200),
    ?assertEqual(undefined,
                 maps:get(rabbitmq_detailed_raft_term, parse_response(Body2), undefined)),
    ok.

queue_filter_raft_metrics_match_limit_test(Config) ->
    %% `^(.|.)*(.|.)*_queue$` matches `a_quorum_queue` only with a match limit above 2000.
    {_, Body} = http_get_with_pal(Config, "/metrics/detailed?family=ra_metrics&queue=%5E(.%7C.)*(.%7C.)*_queue%24", [], 200),
    ?assertEqual(undefined,
                 maps:get(rabbitmq_detailed_raft_term, parse_response(Body), undefined)),
    ok.

queue_filter_combined_with_vhost_test(Config) ->
    %% Combine vhost and queue filters
    {_, Body} = http_get_with_pal(Config,
                                  "/metrics/detailed?family=queue_coarse_metrics&vhost=vhost-1&queue=with-messages",
                                  [], 200),
    Parsed = parse_response(Body),
    Expected = #{#{queue => "vhost-1-queue-with-messages", vhost => "vhost-1"} => [7]},
    ?assertEqual(Expected,
                 map_get(rabbitmq_detailed_queue_messages, Parsed)),
    ok.

queue_filter_multiple_patterns_rejected_test(Config) ->
    http_get_with_pal(Config,
                      "/metrics/detailed?family=queue_coarse_metrics&queue=foo&queue=bar",
                      [], 400),
    ok.

queue_filter_empty_is_ignored_test(Config) ->
    {_, BodyNoFilter} = http_get_with_pal(Config,
                                          "/metrics/detailed?family=queue_coarse_metrics",
                                          [], 200),
    {_, BodyEmpty} = http_get_with_pal(Config,
                                       "/metrics/detailed?family=queue_coarse_metrics&queue=",
                                       [], 200),
    ParsedNoFilter = map_get(rabbitmq_detailed_queue_messages, parse_response(BodyNoFilter)),
    ParsedEmpty = map_get(rabbitmq_detailed_queue_messages, parse_response(BodyEmpty)),
    ?assertEqual(ParsedNoFilter, ParsedEmpty),
    ok.

queue_filter_heap_limit_rejected_test(Config) ->
    {_, Body} = http_get_with_pal(Config,
                                  "/metrics/detailed?family=queue_coarse_metrics&queue="
                                  ++ uri_string:quote("(*LIMIT_HEAP=1)a"),
                                  [], 400),
    ?assertNotEqual(nomatch, string:find(Body, "LIMIT_HEAP")),
    ok.

queue_filter_compile_time_test(Config) ->
    Pattern = ["(*UCP)(?i)[", lists:duplicate(900, "\\d"), "]*",
               lists:duplicate(10, "(?:|z*)"),
               "(?:", lists:duplicate(20, "a*b*"), "){100}z"],
    ?assert(iolist_size(Pattern) =< 2000),
    Path = "/metrics/detailed?family=queue_coarse_metrics&queue="
           ++ uri_string:quote(lists:flatten(Pattern)),
    {Time, _} = timer:tc(fun() -> http_get(Config, Path, [], 200) end, millisecond),
    ?assert(Time < 5000),
    ok.

basic_auth(Config) ->
    http_get(Config, [{"accept-encoding", "deflate"}], 401),
    AuthHeader = rabbit_mgmt_test_util:auth_header("guest", "guest"),
    http_get(Config, [{"accept-encoding", "deflate"}, AuthHeader], 200),

    rabbit_ct_broker_helpers:add_user(Config, <<"monitor">>),
    rabbit_ct_broker_helpers:set_user_tags(Config, 0, <<"monitor">>, [monitoring]),
    MonAuthHeader = rabbit_mgmt_test_util:auth_header("monitor", "monitor"),
    http_get(Config, [{"accept-encoding", "deflate"}, MonAuthHeader], 200),

    rabbit_ct_broker_helpers:add_user(Config, <<"management">>),
    rabbit_ct_broker_helpers:set_user_tags(Config, 0, <<"management">>, [management]),
    MgmtAuthHeader = rabbit_mgmt_test_util:auth_header("management", "management"),
    http_get(Config, [{"accept-encoding", "deflate"}, MgmtAuthHeader], 401),

    rabbit_ct_broker_helpers:delete_user(Config, <<"monitor">>),
    rabbit_ct_broker_helpers:delete_user(Config, <<"management">>).

%% -------------------------------------------------------------------
%% Helpers
%% -------------------------------------------------------------------

publish_via_stream_protocol(Stream, MsgPerBatch, Config) ->
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PublisherId = 98,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PublisherId),
    Payloads = lists:duplicate(MsgPerBatch, <<"m1">>),
    SequenceFrom1 = 1,
    {ok, C3} = stream_test_utils:publish(S, C2, PublisherId, SequenceFrom1, Payloads),

    PublisherId2 = 99,
    {ok, C4} = stream_test_utils:declare_publisher(S, C3, Stream, PublisherId2),
    Payloads2 = lists:duplicate(MsgPerBatch, <<"m2">>),
    SequenceFrom2 = SequenceFrom1 + MsgPerBatch,
    {ok, C5} = stream_test_utils:publish(S, C4, PublisherId2, SequenceFrom2, Payloads2),

    SubscriptionId = 97,
    {ok, C6} = stream_test_utils:subscribe(S, C5, Stream, SubscriptionId, _InitialCredit = 0),
    ok = stream_test_utils:credit(S, SubscriptionId, 1),
    %% delivery of first batch of messages
    {{deliver_v2, SubscriptionId, _CommittedChunkId, _Bin1}, C7} =
        stream_test_utils:receive_stream_commands(S, C6),
    {ok, S, C7}.

dispose_stream_connection(Sock, C0, Stream) ->
    {ok, C1} = stream_test_utils:delete_stream(Sock, C0, Stream),
    {_MetadataUpdateFrame, C2} = stream_test_utils:receive_stream_commands(Sock, C1),
    {ok, _} = stream_test_utils:close(Sock, C2).

http_get(Config, ReqHeaders, CodeExp) ->
    Path = proplists:get_value(prometheus_path, Config, "/metrics"),
    http_get(Config, Path, ReqHeaders, CodeExp).

http_get(Config, Path, ReqHeaders, CodeExp) ->
    Port = rabbit_mgmt_test_util:config_port(Config, tcp_port_prometheus),
    URI = lists:flatten(io_lib:format("http://localhost:~tp~ts", [Port, Path])),
    {ok, {{_HTTP, CodeAct, _}, Headers, Body}} =
        httpc:request(get, {URI, ReqHeaders}, ?HTTPC_OPTS, []),
    ?assertMatch(CodeExp, CodeAct),
    {Headers, Body}.

http_get_with_pal(Config, ReqHeaders, CodeExp) ->
    Path = proplists:get_value(prometheus_path, Config, "/metrics"),
    http_get_with_pal(Config, Path, ReqHeaders, CodeExp).

http_get_with_pal(Config, Path, ReqHeaders, CodeExp) ->
    {Headers, Body} = http_get(Config, Path, ReqHeaders, CodeExp),
    %% Print and log response body - it makes is easier to find why a match failed
    ct:pal(Body),
    {Headers, Body}.

parse_response(Body) ->
    Lines = string:split(Body, "\n", all),
    Metrics = [ parse_metric(L)
                || L = [C|_] <- Lines, C /= $#
              ],
    lists:foldl(fun ({Metric, Label, Value}, MetricMap) ->
                        case re:run(atom_to_list(Metric), "^(telemetry|rabbitmq_identity_info|rabbitmq_build_info)", [{capture, none}]) of
                            match ->
                                MetricMap;
                            _ ->
                                OldLabelMap = maps:get(Metric, MetricMap, #{}),
                                OldValues = maps:get(Label, OldLabelMap, []),
                                NewValues = [Value|OldValues],
                                NewLabelMap = maps:put(Label, NewValues, OldLabelMap),
                                maps:put(Metric, NewLabelMap, MetricMap)
                        end
                end, #{}, Metrics).

parse_metric(M) ->
    case string:lexemes(M, "{}" ) of
        [Metric, Label, Value] ->
            {list_to_atom(Metric), parse_label(Label), parse_value(string:trim(Value))};
        _ ->
            [Metric, Value] = string:split(M, " "),
            {list_to_atom(Metric), undefined, parse_value(string:trim(Value))}
    end.

parse_label(L) ->
    Parts = string:split(L, ",", all),
    maps:from_list([ parse_kv(P) || P <- Parts ]).

parse_kv(KV) ->
    [K, V] = string:split(KV, "="),
    {list_to_atom(K), string:trim(V, both, [$"])}.

parse_value(V) ->
    case lists:all(fun (C) -> C >= $0 andalso C =< $9 end, V) of
        true -> list_to_integer(V);
        _ -> V
    end.

%% Asserts that each metric in the list has exactly one TYPE line
%% in the Prometheus output body.
assert_no_duplicate_type_lines(Body, MetricNames) ->
    lists:foreach(
      fun(MetricName) ->
              Pattern = "^# TYPE " ++ MetricName ++ " ",
              {match, Matches} = re:run(Body, Pattern, [global, multiline]),
              ?assertEqual(1, length(Matches),
                           lists:flatten(
                             io_lib:format("expected exactly one TYPE line for ~s", [MetricName])))
      end, MetricNames).
