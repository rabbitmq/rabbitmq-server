%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(disk_monitor_SUITE).

-include_lib("eunit/include/eunit.hrl").

-compile(export_all).

all() ->
    [
      {group, sequential_tests}
    ].

groups() ->
    [
      {sequential_tests, [], [
          disk_monitor,
          disk_monitor_enable,
          disk_monitor_reenable,
          disk_monitor_disable_with_expired_timer,
          disk_monitor_reenable_with_expired_timer
        ]}
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, Group},
        {rmq_nodes_count, 1}
      ]),
    rabbit_ct_helpers:run_steps(Config1,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

end_per_group(_Group, Config) ->
    rabbit_ct_helpers:run_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Test cases
%% -------------------------------------------------------------------

disk_monitor(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE,
                                      disk_monitor1, [Config]).

disk_monitor1(_Config) ->
    %% Issue: rabbitmq-server #91
    %% os module could be mocked using 'unstick', however it may have undesired
    %% side effects in following tests. Thus, we mock at rabbit_misc level
    ok = rabbit_sup:stop_child(rabbit_disk_monitor_sup),
    ok = rabbit_sup:start_delayed_restartable_child(rabbit_disk_monitor, [1000]),
    Value = rabbit_disk_monitor:get_disk_free(),
    true = is_integer(Value) andalso Value >= 0,
    ok.

disk_monitor_enable(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE,
                                      disk_monitor_enable1, [Config]).

disk_monitor_enable1(_Config) ->
    application:set_env(rabbit, disk_monitor_failure_retries, 20000),
    application:set_env(rabbit, disk_monitor_failure_retry_interval, 100),
    ok = rabbit_sup:stop_child(rabbit_disk_monitor_sup),
    ok = rabbit_sup:start_delayed_restartable_child(rabbit_disk_monitor, [250]),

    Value0 = rabbit_disk_monitor:get_disk_free(),
    true = (is_integer(Value0) andalso Value0 >= 0),
    ok = timer:sleep(500),
    Value1 = rabbit_disk_monitor:get_disk_free(),
    true = (is_integer(Value1) andalso Value1 >= 0),

    application:set_env(rabbit, disk_monitor_failure_retries, 10),
    application:set_env(rabbit, disk_monitor_failure_retry_interval, 120000),
    ok.

disk_monitor_reenable(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE,
                                      disk_monitor_reenable1, [Config]).

disk_monitor_reenable1(_Config) ->
    Timer0 = disk_monitor_timer(),
    ok = rabbit_disk_monitor:set_enabled(true),
    Timer1 = disk_monitor_timer(),
    ?assertNotEqual(Timer0, Timer1),
    ?assertEqual(false, erlang:read_timer(Timer0)),
    ok = rabbit_disk_monitor:set_enabled(false),
    ?assertEqual(false, erlang:read_timer(Timer1)),
    ok = rabbit_disk_monitor:set_enabled(true),
    ?assert(is_integer(erlang:read_timer(disk_monitor_timer()))),
    ok.

disk_monitor_disable_with_expired_timer(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE,
                                      disk_monitor_disable_with_expired_timer1, [Config]).

disk_monitor_disable_with_expired_timer1(_Config) ->
    disk_monitor_expired_timer(false).

disk_monitor_reenable_with_expired_timer(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE,
                                      disk_monitor_reenable_with_expired_timer1, [Config]).

disk_monitor_reenable_with_expired_timer1(_Config) ->
    disk_monitor_expired_timer(true).

disk_monitor_expired_timer(Enabled) ->
    MinInterval = rabbit_disk_monitor:get_min_check_interval(),
    MaxInterval = rabbit_disk_monitor:get_max_check_interval(),
    Limit = rabbit_disk_monitor:get_disk_free_limit(),
    Interval = 2000,
    ok = rabbit_disk_monitor:set_min_check_interval(Interval),
    ok = rabbit_disk_monitor:set_max_check_interval(Interval),
    try
        ok = rabbit_disk_monitor:set_enabled(true),
        Timer = disk_monitor_timer(),
        rabbit_ct_helpers:await_condition(
          fun() -> disk_monitor_timer() =/= Timer end),
        Requests = queue_disk_monitor_calls(Enabled),
        lists:foreach(
          fun(Request) ->
                  ?assertEqual({reply, ok}, gen_server:wait_response(Request, 5000))
          end, Requests),
        rabbit_ct_helpers:consistently(
          ?_assertEqual(undefined, disk_monitor_timer()), 100, 2 * Interval div 100 + 1),
        ok
    after
        ok = rabbit_sup:stop_child(rabbit_disk_monitor_sup),
        ok = rabbit_sup:start_delayed_restartable_child(rabbit_disk_monitor, [Limit]),
        ok = rabbit_disk_monitor:set_min_check_interval(MinInterval),
        ok = rabbit_disk_monitor:set_max_check_interval(MaxInterval),
        ok = rabbit_disk_monitor:set_enabled(true)
    end.

queue_disk_monitor_calls(Enabled) ->
    Pid = whereis(rabbit_disk_monitor),
    ok = sys:suspend(Pid),
    try
        Timer = disk_monitor_timer(),
        Request = gen_server:send_request(Pid, {set_enabled, Enabled}),
        rabbit_ct_helpers:await_condition(
          fun() -> timer_queued_after_request(Pid, Timer, Enabled) end),
        case Enabled of
            true ->
                Disable = gen_server:send_request(Pid, {set_enabled, false}),
                [Request, Disable];
            false ->
                [Request]
        end
    after
        ok = sys:resume(Pid)
    end.

timer_queued_after_request(Pid, Timer, Enabled) ->
    {messages, Messages} = process_info(Pid, messages),
    case lists:dropwhile(
           fun({'$gen_call', _, {set_enabled, Value}}) -> Value =/= Enabled;
              (_) -> true
           end, Messages) of
        [_Request | Rest] ->
            lists:member(update, Rest) orelse lists:member({timeout, Timer, update}, Rest);
        [] ->
            false
    end.

disk_monitor_timer() ->
    %% `timer` is the sixth field of the `state` record in `rabbit_disk_monitor`.
    element(7, sys:get_state(rabbit_disk_monitor)).
