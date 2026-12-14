%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(local_dynamic_SUITE).

-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").

-compile(export_all).

-import(shovel_test_utils, [with_amqp10_session/2, with_amqp10_session/3,
                            amqp10_expect_empty/2,
                            amqp10_publish/4, amqp10_expect_one/2,
                            amqp10_expect_count/3, amqp10_expect/3,
                            amqp10_publish_expect/5, amqp10_subscribe/2,
                            amqp10_declare_queue/3,
                            await_autodelete/2,
                            with_duration_floor/3]).

-define(PARAM, <<"test">>).

all() ->
    [
      {group, tests}
    ].

groups() ->
    [
     {tests, [], [
                  local_to_local_opt_headers,
                  local_to_local_stream_no_ack,
                  local_to_local_delete_dest_queue,
                  local_to_local_stream_credit_flow_no_ack,
                  local_to_local_simple_uri,
                  local_to_local_counters,
                  local_to_local_alarms,
                  amqp091_to_local_message_too_large,
                  amqp091_to_local_message_too_large_after_delete_after,
                  local_to_local_message_too_large,
                  delete_after_duration_validation,
                  security_validation,
                  topic_permission_allowed,
                  topic_permission_refused,
                  internal_exchange_refused,
                  delete_after_duration_autodeletes,
                  redeclare_during_autodelete,
                  delete_after_duration_runs,
                  delete_after_duration_runs_long,
                  delete_after_duration_expired_handled
                 ]}
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config0) ->
    {ok, _} = application:ensure_all_started(amqp10_client),
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:set_config(Config0, [
        {rmq_nodename_suffix, ?MODULE},
      {ignored_crashes, [
          "server_initiated_close,404",
          "writer,send_failed,closed",
          "source_queue_down",
          "dest_queue_down"
        ]}
      ]),
    rabbit_ct_helpers:run_setup_steps(
      Config1,
      rabbit_ct_broker_helpers:setup_steps() ++
          rabbit_ct_client_helpers:setup_steps()).

end_per_suite(Config) ->
    application:stop(amqp10_client),
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(_, Config) ->
    [Node] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    ok = rabbit_ct_broker_helpers:enable_feature_flag(
           Config, [Node], 'rabbitmq_4.0.0'),
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(Testcase, Config0) ->
    SrcQ = list_to_binary(atom_to_list(Testcase) ++ "_src"),
    DestQ = list_to_binary(atom_to_list(Testcase) ++ "_dest"),
    DestQ2 = list_to_binary(atom_to_list(Testcase) ++ "_dest2"),
    VHost = list_to_binary(atom_to_list(Testcase) ++ "_vhost"),
    Config = [{srcq, SrcQ}, {destq, DestQ}, {destq2, DestQ2},
              {alt_vhost, VHost} | Config0],

    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    shovel_test_utils:clear_param(Config, ?PARAM),
    rabbit_ct_broker_helpers:rpc(Config, 0, shovel_test_utils, delete_all_queues, []),
    _ = rabbit_ct_broker_helpers:delete_vhost(Config, ?config(alt_vhost, Config)),
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

local_to_local_opt_headers(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    with_amqp10_session(Config,
      fun (Sess) ->
              shovel_test_utils:set_param(Config, ?PARAM,
                                          [{<<"src-protocol">>, <<"local">>},
                                           {<<"src-queue">>, Src},
                                           {<<"dest-protocol">>, <<"local">>},
                                           {<<"dest-queue">>, Dest},
                                           {<<"dest-add-forward-headers">>, true},
                                           {<<"dest-add-timestamp-header">>, true}
                                          ]),
              SrcAddress = rabbitmq_amqp_address:queue(Src),
              DestAddress = rabbitmq_amqp_address:queue(Dest),
              [Msg] = amqp10_publish_expect(Sess, SrcAddress, DestAddress, <<"hello">>, 1),
              ?assertMatch(#{<<"x-opt-shovel-name">> := ?PARAM,
                             <<"x-opt-shovel-type">> := <<"dynamic">>,
                             <<"x-opt-shovelled-by">> := _,
                             <<"x-opt-shovelled-timestamp">> := _},
                           amqp10_msg:message_annotations(Msg))
      end).

local_to_local_stream_no_ack(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    declare_queue(Config, <<"/">>, Src, [{<<"x-queue-type">>, longstr, <<"stream">>}]),
    declare_queue(Config, <<"/">>, Dest, [{<<"x-queue-type">>, longstr, <<"stream">>}]),
    with_amqp10_session(Config,
      fun (Sess) ->
              shovel_test_utils:set_param(Config, ?PARAM,
                                          [{<<"src-protocol">>, <<"local">>},
                                           {<<"src-queue">>, Src},
                                           {<<"src-predeclared">>, true},
                                           {<<"dest-protocol">>, <<"local">>},
                                           {<<"dest-predeclared">>, true},
                                           {<<"dest-queue">>, Dest},
                                           {<<"ack-mode">>, <<"no-ack">>}
                                          ]),
              DestAddress = rabbitmq_amqp_address:queue(Dest),
              Receiver = amqp10_subscribe(Sess, DestAddress),
              SrcAddress = rabbitmq_amqp_address:queue(Src),
              amqp10_publish(Sess, SrcAddress, <<"tag1">>, 10),
              ?awaitMatch([{_Name, dynamic, {running, _}, #{forwarded := 10}, _}],
                          rabbit_ct_broker_helpers:rpc(Config, 0,
                                                       rabbit_shovel_status, status, []),
                          30000),
              _ = amqp10_expect(Receiver, 10, []),
              amqp10_client:detach_link(Receiver)
      end).

local_to_local_delete_dest_queue(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    %% With the default (non-predeclared) destination, the shovel
    %% auto-recreates the deleted queue and goes back to `running'
    %% on its very next (immediate) reconnect attempt, so the
    %% `{terminated, dest_queue_down}' status below is never reliably
    %% observable. Predeclare the destination and tell the shovel not
    %% to create it itself, so that every reconnect attempt keeps
    %% failing (with a stable `{terminated, "failed to connect to
    %% destination"}' status) instead of racing the shovel's own
    %% automatic recovery.
    declare_queue(Config, <<"/">>, Dest),
    with_amqp10_session(Config,
      fun (Sess) ->
             shovel_test_utils:set_param(Config, ?PARAM,
                                          [{<<"src-protocol">>, <<"local">>},
                                           {<<"src-queue">>, Src},
                                           {<<"dest-protocol">>, <<"local">>},
                                           {<<"dest-queue">>, Dest},
                                           {<<"dest-predeclared">>, true}
                                          ]),
              SrcAddress = rabbitmq_amqp_address:queue(Src),
              DestAddress = rabbitmq_amqp_address:queue(Dest),
              _ = amqp10_publish_expect(Sess, SrcAddress, DestAddress, <<"hello">>, 1),
              ?awaitMatch([{_Name, dynamic, {running, _}, #{forwarded := 1}, _}],
                          rabbit_ct_broker_helpers:rpc(Config, 0,
                                                       rabbit_shovel_status, status, []),
                          30000),
              rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, delete_queue,
                                           [Dest, <<"/">>]),
              ?awaitMatch([{_Name, dynamic,
                            {terminated, "failed to connect to destination"},
                            _, _}],
                          rabbit_ct_broker_helpers:rpc(Config, 0,
                                                       rabbit_shovel_status, status, []),
                          30000)
      end).

local_to_local_stream_credit_flow_no_ack(Config) ->
    local_to_local_stream_credit_flow(Config, <<"no-ack">>).

local_to_local_stream_credit_flow(Config, AckMode) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    VHost = <<"/">>,
    declare_queue(Config, VHost, Src, [{<<"x-queue-type">>, longstr, <<"stream">>}]),
    declare_queue(Config, VHost, Dest, [{<<"x-queue-type">>, longstr, <<"stream">>}]),
    with_amqp10_session(Config,
      fun (Sess) ->
             shovel_test_utils:set_param(Config, ?PARAM,
                                          [{<<"src-protocol">>, <<"local">>},
                                           {<<"src-queue">>, Src},
                                           {<<"src-predeclared">>, true},
                                           {<<"dest-protocol">>, <<"local">>},
                                           {<<"dest-queue">>, Dest},
                                           {<<"dest-predeclared">>, true},
                                           {<<"ack-mode">>, AckMode}
                                          ]),
              DestAddress = rabbitmq_amqp_address:queue(Dest),
              Receiver = amqp10_subscribe(Sess, DestAddress),
              SrcAddress = rabbitmq_amqp_address:queue(Src),
              amqp10_publish(Sess, SrcAddress, <<"tag1">>, 1000),
              ?awaitMatch([{_Name, dynamic, {running, _}, #{forwarded := 1000}, _}],
                          rabbit_ct_broker_helpers:rpc(Config, 0,
                                                       rabbit_shovel_status, status, []),
                          30000),
              _ = amqp10_expect(Receiver, 1000, []),
              amqp10_client:detach_link(Receiver)
      end).

local_to_local_simple_uri(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    Uri = <<"amqp://">>,
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, rabbit_runtime_parameters, set,
           [<<"/">>, <<"shovel">>, ?PARAM, [{<<"src-uri">>,  Uri},
                                            {<<"dest-uri">>, [Uri]},
                                            {<<"src-protocol">>, <<"local">>},
                                            {<<"src-queue">>, Src},
                                            {<<"dest-protocol">>, <<"local">>},
                                            {<<"dest-queue">>, Dest}],
            none]),
    shovel_test_utils:await_shovel(Config, ?PARAM).

local_to_local_counters(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    %% Let's restart the node so the counters are reset
    ok = rabbit_ct_broker_helpers:restart_node(Config, 0),
    with_amqp10_session(
      Config,
      fun (Sess) ->
              ?awaitMatch(#{publishers := 0, consumers := 0},
                          get_global_counters(Config), 30_000),
              shovel_test_utils:set_param(Config, ?PARAM,
                                          [{<<"src-protocol">>, <<"local">>},
                                           {<<"src-queue">>, Src},
                                           {<<"dest-protocol">>, <<"local">>},
                                           {<<"dest-queue">>, Dest}
                                          ]),
              ?awaitMatch(#{publishers := 1, consumers := 1},
                          get_global_counters(Config), 30_000),
              SrcAddress = rabbitmq_amqp_address:queue(Src),
              _ = amqp10_publish(Sess, SrcAddress, <<"tag1">>, 150),
              ?awaitMatch(#{consumers := 1, publishers := 1,
                            messages_received_total := 150,
                            messages_received_confirm_total := 150,
                            messages_routed_total := 150,
                            messages_unroutable_dropped_total := 0,
                            messages_unroutable_returned_total := 0,
                            messages_confirmed_total := 150},
                          get_global_counters(Config), 30_000)
      end).

local_to_local_alarms(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    ShovelArgs = [{<<"src-protocol">>, <<"local">>},
                  {<<"src-queue">>, Src},
                  {<<"dest-protocol">>, <<"local">>},
                  {<<"dest-queue">>, Dest}],
    with_amqp10_session(
      Config,
      fun (Sess) ->
              amqp10_declare_queue(Sess, Src, #{}),
              SrcAddress = rabbitmq_amqp_address:queue(Src),
              amqp10_publish(Sess, SrcAddress, <<"hello">>, 1000),
              rabbit_ct_broker_helpers:set_alarm(Config, 0, disk),
              rabbit_ct_broker_helpers:set_alarm(Config, 0, disk),
              shovel_test_utils:set_param(Config, ?PARAM, ShovelArgs),
              ?awaitMatch({running, blocked}, get_blocked_status(Config), 30000),
              DestAddress = rabbitmq_amqp_address:queue(Dest),
              amqp10_expect_empty(Sess, DestAddress),
              rabbit_ct_broker_helpers:clear_alarm(Config, 0, disk),
              ?awaitMatch({running, running}, get_blocked_status(Config), 30000),
              amqp10_expect_count(Sess, DestAddress, 1000),

              shovel_test_utils:clear_param(Config, ?PARAM),

              amqp10_publish(Sess, SrcAddress, <<"hello">>, 1000),
              rabbit_ct_broker_helpers:set_alarm(Config, 0, disk),
              rabbit_ct_broker_helpers:set_alarm(Config, 0, memory),
              shovel_test_utils:set_param(Config, ?PARAM, ShovelArgs),
              ?awaitMatch({running, blocked}, get_blocked_status(Config), 30000),
              amqp10_expect_empty(Sess, DestAddress),
              rabbit_ct_broker_helpers:clear_alarm(Config, 0, disk),
              ?awaitMatch({running, blocked}, get_blocked_status(Config), 30000),
              amqp10_expect_empty(Sess, DestAddress),
              rabbit_ct_broker_helpers:clear_alarm(Config, 0, memory),
              ?awaitMatch({running, running}, get_blocked_status(Config), 30000),
              amqp10_expect_count(Sess, DestAddress, 1000)
      end).

amqp091_to_local_message_too_large(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    AtLimit = binary:copy(<<"a">>, 999),
    with_amqp10_session(
      Config,
      fun (Sess) ->
              declare_and_publish(Sess, Src, [binary:copy(<<"x">>, 2000), AtLimit]),
              with_max_message_size(
                Config, 1000,
                fun() ->
                        shovel_test_utils:set_param(
                          Config, ?PARAM, shovel_def(<<"amqp091">>, Src, Dest)),
                        Msg = amqp10_expect_one(Sess, rabbitmq_amqp_address:queue(Dest)),
                        ?assertEqual(<<AtLimit/binary, "1">>, amqp10_msg:body_bin(Msg)),
                        amqp10_expect_empty(Sess, rabbitmq_amqp_address:queue(Src))
                end)
      end).

amqp091_to_local_message_too_large_after_delete_after(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    with_amqp10_session(
      Config,
      fun (Sess) ->
              declare_and_publish(Sess, Src, [<<"small">>, binary:copy(<<"x">>, 2000)]),
              with_max_message_size(
                Config, 1000,
                fun() ->
                        shovel_test_utils:set_param_nowait(
                          Config, ?PARAM, [{<<"src-delete-after">>, 1} |
                                           shovel_def(<<"amqp091">>, Src, Dest)]),
                        await_autodelete(Config, ?PARAM),
                        Msg = amqp10_expect_one(Sess, rabbitmq_amqp_address:queue(Dest)),
                        ?assertEqual(<<"small1">>, amqp10_msg:body_bin(Msg)),
                        Large = amqp10_expect_one(Sess, rabbitmq_amqp_address:queue(Src)),
                        ?assertEqual(2001, byte_size(amqp10_msg:body_bin(Large)))
                end)
      end).

local_to_local_message_too_large(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    with_amqp10_session(
      Config,
      fun (Sess) ->
              declare_and_publish(Sess, Src, [binary:copy(<<"x">>, 2000), <<"small">>]),
              with_max_message_size(
                Config, 1000,
                fun() ->
                        shovel_test_utils:set_param(
                          Config, ?PARAM, shovel_def(<<"local">>, Src, Dest)),
                        amqp10_expect_count(Sess, rabbitmq_amqp_address:queue(Dest), 2)
                end)
      end).

delete_after_duration_validation(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    Uri = <<"amqp://">>,
    Set = fun(Duration) ->
                  rabbit_ct_broker_helpers:rpc(
                    Config, 0,
                    rabbit_runtime_parameters, set,
                    [<<"/">>, <<"shovel">>, ?PARAM,
                     [{<<"src-uri">>,  Uri},
                      {<<"dest-uri">>, [Uri]},
                      {<<"src-protocol">>, <<"local">>},
                      {<<"src-queue">>, Src},
                      {<<"dest-protocol">>, <<"local">>},
                      {<<"dest-queue">>, Dest},
                      {<<"src-delete-after-duration">>, Duration}],
                     none])
          end,
    ?assertMatch({error_string, _}, Set(0)),
    ?assertMatch({error_string, _}, Set(<<"whenever">>)),
    ?assertMatch({error_string, _}, Set(100 * 365 * 24 * 60 * 60)),
    ok.

security_validation(Config) ->
    [begin
         ok = rabbit_ct_broker_helpers:add_vhost(Config, U),
         ok = rabbit_ct_broker_helpers:add_user(Config, U, <<"pass">>),
         ok = rabbit_ct_broker_helpers:set_full_permissions(Config, U, U)
     end || U <- [<<"a">>, <<"b">>]],
    try
        A = lookup_user(Config, <<"a">>),
        Def = fun(SrcUri) ->
                      [{<<"src-protocol">>, <<"local">>},
                       {<<"src-uri">>, SrcUri},
                       {<<"src-queue">>, <<"src">>},
                       {<<"dest-protocol">>, <<"local">>},
                       {<<"dest-uri">>, <<"amqp://a:pass@/a">>},
                       {<<"dest-queue">>, <<"dest">>}]
              end,
        [shovel_test_utils:valid_param(Config, Def(Uri), A)
         || Uri <- [<<"amqp://a:pass@unused-host/a">>,
                    <<"amqp://b:pass@unused-host/a">>]],
        [shovel_test_utils:invalid_param(Config, Def(Uri), A)
         || Uri <- [<<"amqp://a@/a">>,
                    <<"amqp://a:@/a">>,
                    <<"amqp://a:@unused-host/a">>,
                    <<"amqp://unused-host/a">>,
                    <<"amqp:///a">>,
                    <<"amqp://guest:guest@unused-host/a">>,
                    <<"amqp://b:@unused-host/a">>,
                    <<"amqp://b@/a">>,
                    <<"amqp://a@unused-host/b">>]]
    after
        [begin
             rabbit_ct_broker_helpers:delete_user(Config, U),
             rabbit_ct_broker_helpers:delete_vhost(Config, U)
         end || U <- [<<"a">>, <<"b">>]]
    end.

topic_permission_allowed(Config) ->
    topic_permission(Config, <<"allowed">>, 1).

topic_permission_refused(Config) ->
    topic_permission(Config, <<"refused">>, 0).

topic_permission(Config, RoutingKey, ExpectedCount) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    declare_and_bind_queue(Config, <<"/">>, <<"amq.topic">>, Dest, RoutingKey),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, rabbit_auth_backend_internal, set_topic_permissions,
           [<<"guest">>, <<"/">>, <<"amq.topic">>, <<"^allowed$">>, <<".*">>,
            <<"acting-user">>]),
    try
        shovel_test_utils:set_param(Config, ?PARAM,
                                    [{<<"src-protocol">>, <<"local">>},
                                     {<<"src-queue">>, Src},
                                     {<<"dest-protocol">>, <<"local">>},
                                     {<<"dest-exchange">>, <<"amq.topic">>},
                                     {<<"dest-exchange-key">>, RoutingKey}]),
        with_amqp10_session(
          Config,
          fun(Sess) ->
                  amqp10_publish(Sess, rabbitmq_amqp_address:queue(Src),
                                 <<"hello">>, 1),
                  expect_dest_count(Sess, Dest, ExpectedCount)
          end),
        SrcCount = 1 - ExpectedCount,
        ?awaitMatch(SrcCount, queue_message_count(Config, Src), 30_000)
    after
        ok = rabbit_ct_broker_helpers:rpc(
               Config, 0, rabbit_auth_backend_internal, clear_topic_permissions,
               [<<"guest">>, <<"/">>, <<"acting-user">>])
    end.

internal_exchange_refused(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    X = <<"internal_exchange_refused">>,
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, 0, <<"/">>),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    #'exchange.declare_ok'{} =
        amqp_channel:call(Ch, #'exchange.declare'{exchange = X,
                                                  type = <<"fanout">>,
                                                  internal = true}),
    #'queue.declare_ok'{} =
        amqp_channel:call(Ch, #'queue.declare'{queue = Dest, durable = true}),
    #'queue.bind_ok'{} =
        amqp_channel:call(Ch, #'queue.bind'{queue = Dest, exchange = X}),
    try
        shovel_test_utils:set_param(Config, ?PARAM,
                                    [{<<"src-protocol">>, <<"local">>},
                                     {<<"src-queue">>, Src},
                                     {<<"dest-protocol">>, <<"local">>},
                                     {<<"dest-exchange">>, X}]),
        with_amqp10_session(
          Config,
          fun(Sess) ->
                  amqp10_publish(Sess, rabbitmq_amqp_address:queue(Src),
                                 <<"hello">>, 1),
                  expect_dest_count(Sess, Dest, 0)
          end),
        ?awaitMatch(1, queue_message_count(Config, Src), 30_000)
    after
        #'exchange.delete_ok'{} =
            amqp_channel:call(Ch, #'exchange.delete'{exchange = X}),
        rabbit_ct_client_helpers:close_channel(Ch),
        rabbit_ct_client_helpers:close_connection(Conn)
    end.

queue_message_count(Config, QName) ->
    {ok, Q} = rabbit_ct_broker_helpers:rpc(
                Config, 0, rabbit_amqqueue, lookup,
                [rabbit_misc:r(<<"/">>, queue, QName)]),
    [{messages, N}] = rabbit_ct_broker_helpers:rpc(
                        Config, 0, rabbit_amqqueue, info, [Q, [messages]]),
    N.

expect_dest_count(Sess, Dest, 0) ->
    timer:sleep(1000),
    amqp10_expect_empty(Sess, rabbitmq_amqp_address:queue(Dest));
expect_dest_count(Sess, Dest, Count) ->
    amqp10_expect_count(Sess, rabbitmq_amqp_address:queue(Dest), Count).

lookup_user(Config, Name) ->
    {ok, User} = rabbit_ct_broker_helpers:rpc(Config, 0,
      rabbit_access_control, check_user_login, [Name, []]),
    User.

delete_after_duration_autodeletes(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    %% duration to be coerced to the floor
    Duration = 1,
    Floor = 15,
    with_duration_floor(Config, Floor, fun() ->
        Before = erlang:monotonic_time(millisecond),
        set_duration_shovel(Config, Src, Dest, Duration),
        await_autodelete(Config, ?PARAM),
        Elapsed = erlang:monotonic_time(millisecond) - Before,
        ?assert(Elapsed >= Floor * 1000)
    end),
    ok.

redeclare_during_autodelete(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    SrcAddress = rabbitmq_amqp_address:queue(Src),
    DestAddress = rabbitmq_amqp_address:queue(Dest),
    Def = [{<<"src-protocol">>, <<"local">>}, {<<"src-queue">>, Src},
           {<<"dest-protocol">>, <<"local">>}, {<<"dest-queue">>, Dest}],
    shovel_test_utils:set_param(Config, ?PARAM, [{<<"src-delete-after">>, 1} | Def]),
    try
        shovel_test_utils:delay_next_shovel_lock(Config, 0),
        with_amqp10_session(Config, fun(Sess) ->
            [_] = amqp10_publish_expect(Sess, SrcAddress, DestAddress, <<"first">>, 1),
            Cleanup = receive {awaiting_shovel_lock, Pid} -> Pid
                      after 10_000 -> ct:fail(cleanup_did_not_start)
                      end,
            Ref = monitor(process, Cleanup),
            try
                shovel_test_utils:set_param(Config, ?PARAM, Def),
                [_] = amqp10_publish_expect(Sess, SrcAddress, DestAddress, <<"before-cleanup">>, 1)
            after
                Cleanup ! resume
            end,
            receive {'DOWN', Ref, process, Cleanup, Reason} -> ?assertEqual(normal, Reason)
            after 10_000 -> ct:fail(cleanup_did_not_finish)
            end,
            ?assertNotEqual(not_found, shovel_test_utils:get_shovel_status(Config, ?PARAM)),
            [Msg] = amqp10_publish_expect(Sess, SrcAddress, DestAddress, <<"replacement">>, 1),
            ?assertEqual(<<"replacement1">>, amqp10_msg:body_bin(Msg))
        end)
    after
        rabbit_ct_broker_helpers:rpc(Config, meck, unload, [rabbit_shovel_locks])
    end.

delete_after_duration_runs(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    with_amqp10_session(Config,
      fun (Sess) ->
              set_duration_shovel(Config, Src, Dest, 300),
              _ = amqp10_publish_expect(Sess, rabbitmq_amqp_address:queue(Src),
                                        rabbitmq_amqp_address:queue(Dest),
                                        <<"hello">>, 1),
              ?assert(lists:member(
                        shovel_test_utils:get_shovel_status(Config, ?PARAM),
                        [running, flow]))
      end).

delete_after_duration_runs_long(Config) ->
    Src = ?config(srcq, Config),
    Dest = ?config(destq, Config),
    MaxSeconds = 10 * 365 * 24 * 60 * 60,
    set_duration_shovel(Config, Src, Dest, MaxSeconds),
    ?assert(lists:member(shovel_test_utils:get_shovel_status(Config, ?PARAM),
                         [running, flow])).

delete_after_duration_expired_handled(_Config) ->
    ?assertEqual({stop, {shutdown, autodelete}},
                 rabbit_local_shovel:handle_source(
                   {internal, delete_after_duration_expired}, #{})),
    ok.

%%----------------------------------------------------------------------------
set_duration_shovel(Config, Src, Dest, Duration) ->
    shovel_test_utils:set_param(
      Config, ?PARAM,
      [{<<"src-protocol">>, <<"local">>},
       {<<"src-queue">>, Src},
       {<<"dest-protocol">>, <<"local">>},
       {<<"dest-queue">>, Dest},
       {<<"src-delete-after">>, <<"never">>},
       {<<"src-delete-after-duration">>, Duration}]).

declare_queue(Config, VHost, QName) ->
    declare_queue(Config, VHost, QName, []).

declare_queue(Config, VHost, QName, Args) ->
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, 0, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    ?assertEqual(
       {'queue.declare_ok', QName, 0, 0},
       amqp_channel:call(
         Ch, #'queue.declare'{queue = QName, durable = true, arguments = Args})),
    rabbit_ct_client_helpers:close_channel(Ch),
    rabbit_ct_client_helpers:close_connection(Conn).

declare_and_bind_queue(Config, VHost, Exchange, QName, RoutingKey) ->
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, 0, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    ?assertEqual(
       {'queue.declare_ok', QName, 0, 0},
       amqp_channel:call(
         Ch, #'queue.declare'{queue = QName, durable = true,
                              arguments = [{<<"x-queue-type">>, longstr, <<"classic">>}]})),
    ?assertMatch(
       #'queue.bind_ok'{},
       amqp_channel:call(Ch, #'queue.bind'{
                                queue = QName,
                                exchange = Exchange,
                                routing_key = RoutingKey
                               })),
    rabbit_ct_client_helpers:close_channel(Ch),
    rabbit_ct_client_helpers:close_connection(Conn).

declare_exchange(Config, VHost, Exchange) ->
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, 0, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    ?assertMatch(
       #'exchange.declare_ok'{},
       amqp_channel:call(Ch, #'exchange.declare'{exchange = Exchange})),
    rabbit_ct_client_helpers:close_channel(Ch),
    rabbit_ct_client_helpers:close_connection(Conn).

delete_queue(Name, VHost) ->
    QName = rabbit_misc:r(VHost, queue, Name),
    case rabbit_amqqueue:lookup(QName) of
        {ok, Q} ->
            {ok, _} = rabbit_amqqueue:delete(Q, false, false, <<"dummy">>);
        _ ->
            ok
    end.

declare_and_publish(Sess, QName, Payloads) ->
    amqp10_declare_queue(Sess, QName, #{}),
    Address = rabbitmq_amqp_address:queue(QName),
    [amqp10_publish(Sess, Address, Payload, 1) || Payload <- Payloads],
    ok.

shovel_def(SrcProtocol, Src, Dest) ->
    [{<<"src-protocol">>, SrcProtocol},
     {<<"src-queue">>, Src},
     {<<"src-predeclared">>, true},
     {<<"dest-protocol">>, <<"local">>},
     {<<"dest-queue">>, Dest}].

with_max_message_size(Config, MaxMessageSize, Fun) ->
    Default = rabbit_ct_broker_helpers:rpc(Config, 0, persistent_term, get,
                                           [max_message_size]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, persistent_term, put,
                                      [max_message_size, MaxMessageSize]),
    try
        Fun()
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, persistent_term, put,
                                          [max_message_size, Default])
    end.

get_global_counters(Config) ->
    get_global_counters0(Config, #{protocol => 'local-shovel'}).

get_global_counters0(Config, Key) ->
    Overview = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_global_counters, overview, []),
    maps:get(Key, Overview).

get_blocked_status(Config) ->
    case rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_shovel_status, status, []) of
        [{_, _, {Status, PropList}, _, _}] ->
            {Status, proplists:get_value(blocked_status, PropList)};
        _ ->
            empty
    end.
