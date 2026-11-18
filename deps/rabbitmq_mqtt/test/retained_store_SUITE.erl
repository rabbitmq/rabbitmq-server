%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(retained_store_SUITE).
-compile([export_all, nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").
-include("rabbit_mqtt_packet.hrl").

-import(util, [connect/2, connect/3, non_clean_sess_opts/0]).
-import(rabbit_ct_broker_helpers, [rpc/6]).

-define(VHOST, <<"/">>).
-define(RPC_TIMEOUT, 60_000).
-define(DELIVERY_TIMEOUT_MS, 10_000).
-define(NO_DELIVERY_TIMEOUT_MS, 500).

all() ->
    [{group, dets},
     {group, ets},
     {group, noop},
     {group, matching},
     {group, lifecycle}].

groups() ->
    [{ets, [], legacy_backend_cases()},
     {noop, [], [legacy_backend_skips_wildcard_replay]},
     {lifecycle, [], [store_start_failure_does_not_refuse_connect,
                       store_start_failure_disconnects_replay,
                       store_start_failure_keeps_a_qos0_subscription,
                       store_start_failure_fails_retained_publishes,
                       requests_wait_for_the_next_store_start,
                       store_start_is_retried_by_the_retainer,
                       retained_supervisor_restart_keeps_connections]},
     {dets, [], legacy_backend_cases()},
     {matching, [], [replay_metrics, concurrent_retained_publishers,
                     qos0_retained_publishes_resume_after_credit,
                     unfinished_retained_writes_pause_the_connection,
                     retainer_exit_fails_pending_retained_writes,
                     retainer_exit_during_replay_disconnects,
                     pipelined_retained_writes,
                     retain_flag_is_set_when_retain_as_published_is_off,
                     subscription_identifier_is_sent,
                     message_expiry_interval_is_decremented_once,
                     receive_maximum_is_not_exceeded,
                     an_unacknowledged_retained_message_is_redelivered,
                     qos_is_the_minimum_of_message_and_subscription,
                     overlapping_filters_are_served_separately,
                     match_failure_disconnects,
                     match_failure_keeps_a_qos0_subscription,
                     match_exception_disconnects,
                     resubscribe_with_different_qos_replays_every_page,
                     default_replay_limit_and_infinity,
                     replay_limit_is_per_filter_across_pages,
                     zero_replay_limit_preserves_live_subscriptions,
                     slow_page_does_not_block_unsubscribe,
                     resubscribe_cancels_a_slow_page,
                     resubscribe_with_the_same_options_restarts_replay,
                     disconnect_cancels_a_slow_page,
                     qos1_replay_does_not_wait_for_acknowledgements,
                     live_backlog_does_not_block_replay,
                     classic_queue_priorities_are_declared,
                     replayed_messages_overtake_queued_live_messages,
                     qos1_replay_survives_queued_expiry,
                     oversized_replay_messages_do_not_stall,
                     qos0_replay_releases_credit,
                     rejected_replay_messages_do_not_stall,
                     replay_queue_delivery_failure,
                     replay_queue_missing,
                     a_later_page_failure_disconnects,
                     replay_pauses_for_resource_alarms,
                     unsubscribe_cancels_a_paused_traversal]}].

legacy_backend_cases() ->
    [legacy_backend_skips_wildcard_replay,
     expired_after_slow_write,
     retained_will_expiry,
     retained_will_is_routed_without_a_retainer,
     puback_waits_for_retention,
     puback_waits_for_retention_with_subscribers,
     puback_waits_for_retained_deletion,
     retention_failure_does_not_ack,
     retained_deletion_failure_does_not_ack,
     acknowledged_zero_expiry_clears_retention,
     subscribe_after_retainer_restart,
     exact_lookup_failure_disconnects].

suite() -> [{timetrap, {minutes, 2}}].

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config.

end_per_suite(Config) -> Config.

init_per_group(Group, Config0) ->
    Mod = case Group of
              _ when Group =:= dets; Group =:= lifecycle -> rabbit_mqtt_retained_msg_store_dets;
              ets -> rabbit_mqtt_retained_msg_store_ets;
              noop -> rabbit_mqtt_retained_msg_store_noop;
              matching -> rabbit_mqtt_retained_msg_store_test
          end,
    Suffix = rabbit_ct_helpers:testcase_absname(Config0, "", "-"),
    Config = rabbit_ct_helpers:set_config(Config0,
               [{mqtt_version, v5}, {backend, Mod}, {rmq_nodename_suffix, Suffix},
                {start_rmq_with_plugins_disabled, true}]),
    Config1 = rabbit_ct_helpers:run_setup_steps(Config,
                [fun(Conf) -> rabbit_ct_helpers:merge_app_env(Conf,
                                [{rabbitmq_mqtt, [{retained_message_store, Mod}]}]) end] ++
                rabbit_ct_broker_helpers:setup_steps()),
    case Group of
        matching -> load_test_module(Config1, rabbit_mqtt_retained_msg_store_test);
        _ -> ok
    end,
    util:enable_plugin(Config1, rabbitmq_mqtt),
    case rabbit_ct_helpers:get_config(Config1, websocket, false) of
        true -> util:enable_plugin(Config1, rabbitmq_web_mqtt);
        false -> ok
    end,
    Config1.

end_per_group(_, Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config, rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase),
    Mod = rabbit_ct_helpers:get_config(Config, backend),
    case Mod of
        rabbit_mqtt_retained_msg_store_test ->
            load_test_module(Config, Mod),
            rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
            Tab = rpc(Config, 0, rabbit_mqtt_util, vhost_name_to_table_name, [?VHOST], ?RPC_TIMEOUT),
            true = rpc(Config, 0, ets, delete_all_objects, [Tab], ?RPC_TIMEOUT);
        _ -> ok
    end,
    Config.

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

load_test_module(Config, Module) ->
    {Module, Binary, Filename} = code:get_object_code(Module),
    {module, Module} = rpc(Config, 0, code, load_binary,
                           [Module, Filename, Binary], ?RPC_TIMEOUT),
    ok.

concurrent_retained_publishers(Config) ->
    with_delayed_writes(Config, fun() ->
        Parent = self(),
        Tag = make_ref(),
        [spawn_link(fun() ->
            C = connect(client_id(?FUNCTION_NAME), Config),
            try
                [begin
                     Topic = iolist_to_binary(io_lib:format("load/~b/~b", [I, J])),
                     {ok, _} = emqtt:publish(C, Topic, <<"value">>, [{retain, true}, {qos, 1}])
                 end || J <- lists:seq(1, 10)],
                Parent ! {Tag, I}
            after emqtt:disconnect(C) end
        end) || I <- lists:seq(1, 100)],
        [receive {Tag, _} -> ok after 30000 -> ct:fail(publisher_did_not_finish) end
         || _ <- lists:seq(1, 100)],
        ?assertEqual(1000, length(retained(Config, <<"load/#">>)))
    end).

qos0_retained_publishes_resume_after_credit(Config) ->
    with_delayed_writes(Config, fun() ->
        C = connect(client_id(?FUNCTION_NAME), Config),
        try
            [ok = emqtt:publish(C, <<"load/qos0">>, integer_to_binary(I),
                                [{retain, true}, {qos, 0}]) || I <- lists:seq(1, 100)],
            await_stored(Config, <<"load/qos0">>, <<"100">>)
        after emqtt:disconnect(C) end
    end).

unfinished_retained_writes_pause_the_connection(Config) ->
    Tag = make_ref(),
    ok = rpc(Config, 0, application, set_env,
             [rabbitmq_mqtt, retained_store_test_control,
              #{writes => pending, observer => self(), tag => Tag}], ?RPC_TIMEOUT),
    C = connect(client_id(?FUNCTION_NAME), Config),
    try
        [begin
             Topic = <<"bounded/", (integer_to_binary(I))/binary>>,
             ok = emqtt:publish(C, Topic, <<"value">>, [{retain, true}, {qos, 0}]),
             timer:sleep(10)
         end || I <- lists:seq(1, 40)],
        {Retainer, First} = submitted_writes(Tag, 32),
        Retainer ! {rabbit_mqtt_retained_msg_store_test, complete, [{Ref, ok} || Ref <- First]},
        {Retainer, Rest} = submitted_writes(Tag, 8),
        Retainer ! {rabbit_mqtt_retained_msg_store_test, complete, [{Ref, ok} || Ref <- Rest]},
        rabbit_ct_helpers:eventually(
          ?_assertEqual(40, length(retained(Config, <<"bounded/#">>))), 100, 50)
    after
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

retainer_exit_fails_pending_retained_writes(Config) ->
    Tag = make_ref(),
    ok = rpc(Config, 0, application, set_env,
             [rabbitmq_mqtt, retained_store_test_control,
              #{writes => pending, observer => self(), tag => Tag}], ?RPC_TIMEOUT),
    C = connect(client_id(?FUNCTION_NAME), Config),
    try
        Parent = self(),
        spawn_link(fun() -> Parent ! {published, emqtt:publish(C, <<"down/a">>, <<"value">>,
                                                                  [{retain, true}, {qos, 1}])} end),
        {Retainer, [_]} = submitted_writes(Tag, 1),
        true = rpc(Config, 0, erlang, exit, [Retainer, kill], ?RPC_TIMEOUT),
        receive {published, Result} ->
                    ?assertMatch({ok, #{reason_code_name := implementation_specific_error}}, Result)
        after 5000 -> ct:fail(retained_write_not_failed)
        end
    after
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

retainer_exit_during_replay_disconnects(Config) ->
    retain(Config, <<"down/a">>, <<"a">>),
    Before = metrics_snapshot(Config),
    C = connect(client_id(?FUNCTION_NAME), Config),
    unlink(C),
    Monitor = monitor(process, C),
    Tag = make_ref(),
    Gate = rpc(Config, 0, erlang, spawn, [rabbit_mqtt_retained_msg_store_test, gate, [Tag]], ?RPC_TIMEOUT),
    ok = rpc(Config, 0, application, set_env,
             [rabbitmq_mqtt, retained_store_test_control,
              #{observer => self(), tag => Tag, gate_first => true, gate => Gate}], ?RPC_TIMEOUT),
    try
        {ok, _, [1]} = emqtt:subscribe(C, <<"down/+">>, qos1),
        receive {Tag, {page, start, Gate}} -> ok
        after 5000 -> ct:fail(first_page_not_started)
        end,
        Retainer = rpc(Config, 0, rabbit_mqtt_retainer, whereis, [?VHOST], ?RPC_TIMEOUT),
        true = rpc(Config, 0, erlang, exit, [Retainer, kill], ?RPC_TIMEOUT),
        receive
            {'DOWN', Monitor, process, C, {shutdown, {disconnected, 131, _}}} -> ok;
            {'DOWN', Monitor, process, C, Reason} -> ct:fail({unexpected_disconnect, Reason})
        after 5000 -> ct:fail(subscriber_not_disconnected)
        end,
        rabbit_ct_helpers:eventually(?_assertEqual([], util:all_connection_pids(Config)), 50, 100),
        After = metrics_snapshot(Config),
        ?assertEqual(1, metric_count(replays_total, error, After) - metric_count(replays_total, error, Before)),
        ?assertEqual(0, metric_count(replays_total, cancelled, After) - metric_count(replays_total, cancelled, Before))
    after
        rpc(Config, 0, erlang, send, [Gate, {Tag, continue}], ?RPC_TIMEOUT),
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

submitted_writes(Tag, Count) -> submitted_writes(Tag, Count, undefined, []).

submitted_writes(Tag, Count, Retainer, Refs) when length(Refs) >= Count ->
    receive {Tag, {writes, _, Writes}} -> ct:fail({unexpected_writes, length(Refs), Writes})
    after ?NO_DELIVERY_TIMEOUT_MS -> {Retainer, Refs}
    end;
submitted_writes(Tag, Count, _, Refs) ->
    receive {Tag, {writes, Retainer, Writes}} ->
        submitted_writes(Tag, Count, Retainer, Refs ++ [maps:get(ref, W) || W <- Writes])
    after 5000 -> ct:fail({missing_writes, length(Refs), Count})
    end.

pipelined_retained_writes(Config) ->
    with_delayed_writes(Config, fun() ->
        C = connect(client_id(?FUNCTION_NAME), Config),
        try
            ok = util:publish_retained_burst(C, [{<<"load/ordered">>, integer_to_binary(I)} || I <- lists:seq(1, 100)]),
            await_stored(Config, <<"load/ordered">>, <<"100">>)
        after emqtt:disconnect(C) end
    end).

with_delayed_writes(Config, Fun) ->
    Keys = [retained_message_store_max_in_flight, retained_store_test_control],
    Previous = [{K, rpc(Config, 0, application, get_env, [rabbitmq_mqtt, K], ?RPC_TIMEOUT)} || K <- Keys],
    try
        ok = rpc(Config, 0, application, set_env,
                 [rabbitmq_mqtt, retained_message_store_max_in_flight, 128], ?RPC_TIMEOUT),
        ok = rpc(Config, 0, application, set_env,
                 [rabbitmq_mqtt, retained_store_test_control, #{writes => {delay, 5}}], ?RPC_TIMEOUT),
        ok = restart_retainer(Config),
        Fun()
    after
        [case Value of
             undefined -> rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, K], ?RPC_TIMEOUT);
             {ok, V} -> rpc(Config, 0, application, set_env, [rabbitmq_mqtt, K, V], ?RPC_TIMEOUT)
         end || {K, Value} <- Previous],
        restart_retainer(Config)
    end.

restart_retainer(Config) ->
    ok = rpc(Config, 0, supervisor, terminate_child, [rabbit_mqtt_retainer_sup, ?VHOST], ?RPC_TIMEOUT),
    {ok, _} = rpc(Config, 0, supervisor, restart_child, [rabbit_mqtt_retainer_sup, ?VHOST], ?RPC_TIMEOUT),
    ok.

retained(Config, Topic) ->
    Retainer = rpc(Config, 0, rabbit_mqtt_retainer_sup, start_child_for_vhost,
                   [?VHOST], ?RPC_TIMEOUT),
    rpc(Config, 0, rabbit_mqtt_retainer, fetch, [Retainer, Topic], ?RPC_TIMEOUT).

subscribe_after_retainer_restart(Config) ->
    Topic = <<"restart/retained">>,
    retain(Config, Topic, <<"value">>),
    C = connect(client_id(?FUNCTION_NAME), Config),
    try
        ok = restart_retainer(Config),
        {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
        ?assertEqual([{Topic, <<"value">>}], collect(C)),
        ?assertEqual(pong, emqtt:ping(C))
    after emqtt:disconnect(C) end.

retain(Config, Topic, Payload) -> retain(Config, Topic, Payload, #{}).

retain(Config, Topic, Payload, Props) ->
    C = connect(client_id(?FUNCTION_NAME), Config),
    {ok, _} = emqtt:publish(C, Topic, Props, Payload, [{retain, true}, {qos, 1}]),
    ok = emqtt:disconnect(C).

await_stored(Config, Topic, Payload) ->
    rabbit_ct_helpers:eventually(
      ?_assertMatch([{Topic, #mqtt_msg{payload = Payload}}], retained(Config, Topic)), 100, 50).

expired_after_slow_write(Config) ->
    {Module, Binary, Filename} = code:get_object_code(?MODULE),
    {module, Module} = rabbit_ct_broker_helpers:rpc(Config, code, load_binary,
                                                    [Module, Filename, Binary]),
    Mod = rabbit_ct_helpers:get_config(Config, backend),
    ok = rabbit_ct_broker_helpers:rpc(Config, meck, new, [Mod, [passthrough, no_link]]),
    SlowWrite = fun(Writes, State) ->
                        case lists:any(fun(W) -> maps:get(message, W) =/= undefined end, Writes) of
                            true -> timer:sleep(1800);
                            false -> ok
                        end,
                        meck:passthrough([Writes, State])
                end,
    ok = rabbit_ct_broker_helpers:rpc(Config, meck, expect, [Mod, store_batch, SlowWrite]),
    Pub = util:connect(<<"slow-write-expiry-pub">>, Config),
    Sub = util:connect(<<"slow-write-expiry-sub">>, Config),
    try
        {ok, _} = emqtt:publish(Pub, <<"expiry/slow-write">>, #{'Message-Expiry-Interval' => 1},
                               <<"expired">>, [{retain, true}, {qos, 1}]),
        {ok, _, _} = emqtt:subscribe(Sub, <<"expiry/slow-write">>, qos0),
        receive
            {publish, Msg} -> ct:fail({expired_retained_message_delivered, Msg})
        after 1500 -> ok
        end
    after
        rabbit_ct_broker_helpers:rpc(Config, meck, unload, [Mod]),
        emqtt:disconnect(Pub),
        emqtt:disconnect(Sub)
    end.

retained_will_expiry(Config) ->
    Pub = util:connect(<<"retained-will-pub">>, Config,
                       [{will_retain, true}, {will_qos, 1}, {will_topic, <<"expiry/will">>},
                        {will_payload, <<"will">>},
                        {will_props, #{'Will-Delay-Interval' => 30, 'Message-Expiry-Interval' => 100}}]),
    ok = emqtt:disconnect(Pub, 4),
    timer:sleep(200),
    Sub = util:connect(<<"retained-will-sub">>, Config),
    try
        {ok, _, _} = emqtt:subscribe(Sub, <<"expiry/will">>, qos1),
        receive
            {publish, #{properties := #{'Message-Expiry-Interval' := Expiry}}} when Expiry =< 100 -> ok;
            {publish, Msg} -> ct:fail({retained_will_expiry_increased, Msg})
        after 5000 -> ct:fail(no_will_replay)
        end
    after
        emqtt:disconnect(Sub)
    end.

retained_will_is_routed_without_a_retainer(Config) ->
    Topic = <<"will/without/retainer">>,
    Sub = connect(client_id(?FUNCTION_NAME), Config),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, qos1),
    Pub = util:connect(<<"will-without-retainer-pub">>, Config,
                       [{will_retain, true}, {will_qos, 1}, {will_topic, Topic},
                        {will_payload, <<"will">>}]),
    ok = rpc(Config, 0, supervisor, terminate_child, [rabbit_mqtt_retainer_sup, ?VHOST], ?RPC_TIMEOUT),
    try
        ok = emqtt:disconnect(Pub, 4),
        ?assertEqual([{Topic, <<"will">>}], collect(Sub))
    after
        {ok, _} = rpc(Config, 0, supervisor, restart_child, [rabbit_mqtt_retainer_sup, ?VHOST],
                      ?RPC_TIMEOUT),
        emqtt:disconnect(Sub)
    end.

overlapping_filters_are_served_separately(Config) ->
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    C = connect(client_id(?FUNCTION_NAME), Config),
    {ok, _, [1, 1]} = emqtt:subscribe(C, [{<<"sport/#">>, qos1},
                                          {<<"sport/+">>, qos1}]),
    ?assertEqual([{<<"sport/tennis">>, <<"m1">>},
                  {<<"sport/tennis">>, <<"m1">>}], collect(C)),
    ok = emqtt:disconnect(C).

retain_flag_is_set_when_retain_as_published_is_off(Config) ->
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    retain(Config, <<"sport/football">>, <<"m2">>),
    [begin
         C = connect(client_id(?FUNCTION_NAME), Config),
         {ok, _, [QoS]} = emqtt:subscribe(C, [{<<"sport/+">>, [{rap, false}, {qos, QoS}]}]),
         lists:foreach(
           fun(_) ->
                   receive {publish, #{client_pid := C, retain := Retain}} ->
                               ?assert(Retain)
                   after ?DELIVERY_TIMEOUT_MS ->
                             ct:fail("missing retained message")
                   end
           end, [1, 2]),
         ok = emqtt:disconnect(C)
     end || QoS <- [0, 1]].

subscription_identifier_is_sent(Config) ->
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    [begin
         C = connect(client_id(?FUNCTION_NAME), Config),
         {ok, _, [QoS]} = emqtt:subscribe(C, #{'Subscription-Identifier' => 42},
                                          [{<<"sport/#">>, [{qos, QoS}]}]),
         receive {publish, #{client_pid := C,
                             topic := <<"sport/tennis">>,
                             properties := Props}} ->
                     ?assertMatch(#{'Subscription-Identifier' := 42}, Props)
         after ?DELIVERY_TIMEOUT_MS ->
                   ct:fail("did not receive the retained message")
         end,
         ok = emqtt:disconnect(C)
     end || QoS <- [0, 1]].

message_expiry_interval_is_decremented_once(Config) ->
    Interval = 100,
    retain(Config, <<"sport/tennis">>, <<"m1">>,
           #{'Message-Expiry-Interval' => Interval}),
    Waited = 5,
    timer:sleep(timer:seconds(Waited)),
    C = connect(client_id(?FUNCTION_NAME), Config),
    {ok, _, [1]} = emqtt:subscribe(C, [{<<"sport/#">>, [{qos, 1}]}]),
    receive {publish, #{client_pid := C,
                        properties := #{'Message-Expiry-Interval' := MEI}}} ->
                %% The interval is rounded down when it is stored and when it is delivered.
                ?assert(MEI =< Interval - Waited),
                ?assert(MEI > Interval - 2 * Waited)
    after ?DELIVERY_TIMEOUT_MS ->
              ct:fail("did not receive the retained message")
    end,
    ok = emqtt:disconnect(C).

receive_maximum_is_not_exceeded(Config) ->
    ReceiveMax = 2,
    Total = 5,
    Topics = [<<"t/", (integer_to_binary(N))/binary>> || N <- lists:seq(1, Total)],
    lists:foreach(fun(T) -> retain(Config, T, T) end, Topics),
    C = connect(client_id(?FUNCTION_NAME), Config,
                [{properties, #{'Receive-Maximum' => ReceiveMax}},
                 {auto_ack, never}]),
    {ok, _, [1]} = emqtt:subscribe(C, [{<<"t/+">>, [{qos, 1}]}]),
    ?assertEqual(ReceiveMax, length(collect(C))),
    ok = emqtt:disconnect(C).

an_unacknowledged_retained_message_is_redelivered(Config) ->
    ClientId = client_id(?FUNCTION_NAME),
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    C1 = connect(ClientId, Config, non_clean_sess_opts() ++ [{auto_ack, never}]),
    {ok, _, [1]} = emqtt:subscribe(C1, [{<<"sport/#">>, [{qos, 1}]}]),
    receive {publish, #{client_pid := C1,
                        payload := <<"m1">>,
                        dup := false}} -> ok
    after ?DELIVERY_TIMEOUT_MS ->
              ct:fail("did not receive the retained message")
    end,
    ok = emqtt:disconnect(C1),

    C2 = connect(ClientId, Config, non_clean_sess_opts()),
    receive {publish, #{client_pid := C2,
                        topic := <<"sport/tennis">>,
                        payload := <<"m1">>,
                        dup := true}} -> ok
    after ?DELIVERY_TIMEOUT_MS ->
              ct:fail("the unacknowledged retained message was not redelivered")
    end,
    ok = emqtt:disconnect(C2),
    Clean = connect(ClientId, Config, [{clean_start, true}]),
    ok = emqtt:disconnect(Clean).

qos_is_the_minimum_of_message_and_subscription(Config) ->
    C = connect(client_id(?FUNCTION_NAME), Config),
    {ok, _} = emqtt:publish(C, <<"t/qos1">>, #{}, <<"m1">>,
                            [{retain, true}, {qos, 1}]),
    ok = emqtt:publish(C, <<"t/qos0">>, #{}, <<"m0">>,
                       [{retain, true}, {qos, 0}]),
    await_stored(Config, <<"t/qos1">>, <<"m1">>),
    await_stored(Config, <<"t/qos0">>, <<"m0">>),
    ok = emqtt:disconnect(C),
    C1 = connect(client_id(?FUNCTION_NAME), Config),
    {ok, _, [1]} = emqtt:subscribe(C1, [{<<"t/+">>, [{qos, 1}]}]),
    ?assertEqual([{<<"m0">>, ?QOS_0}, {<<"m1">>, ?QOS_1}],
                 lists:sort(collect_qos(C1))),
    ok = emqtt:disconnect(C1),
    C2 = connect(client_id(?FUNCTION_NAME), Config),
    {ok, _, [0]} = emqtt:subscribe(C2, [{<<"t/+">>, [{qos, 0}]}]),
    ?assertEqual([{<<"m0">>, ?QOS_0}, {<<"m1">>, ?QOS_0}],
                 lists:sort(collect_qos(C2))),
    ok = emqtt:disconnect(C2).

legacy_backend_skips_wildcard_replay(Config) ->
    lists:foreach(fun(Version) ->
        legacy_backend_skips_wildcard_replay(
            Config, rabbit_ct_helpers:set_config(Config, {mqtt_version, Version}))
    end, [v4, v5]).

legacy_backend_skips_wildcard_replay(Config, ClientConfig) ->
    retain(ClientConfig, <<"legacy/topic">>, <<"retained">>),
    C = connect(client_id(?FUNCTION_NAME), ClientConfig),
    Retainer = rpc(Config, 0, rabbit_mqtt_retainer_sup, start_child_for_vhost, [?VHOST], ?RPC_TIMEOUT),
    ok = rpc(Config, 0, sys, suspend, [Retainer], ?RPC_TIMEOUT),
    try
        Ref = subscribe_async(C, <<"legacy/#">>, qos1),
        receive {Ref, Result} -> ?assertMatch({ok, _, [1]}, Result)
        after 1000 -> ct:fail(legacy_subscription_waited_for_the_retainer) end,
        ?assertEqual(pong, emqtt:ping(C)),
        ?assertEqual({message_queue_len, 0},
                     rpc(Config, 0, erlang, process_info, [Retainer, message_queue_len], ?RPC_TIMEOUT)),
        ?assertEqual([], collect(C, 100, [])),
        {ok, _} = emqtt:publish(C, <<"legacy/live">>, <<"live">>, [{qos, 1}]),
        ?assertEqual([{<<"legacy/live">>, <<"live">>}], collect(C)),
        {ok, _, _} = emqtt:unsubscribe(C, <<"legacy/#">>),
        ok = rpc(Config, 0, sys, resume, [Retainer], ?RPC_TIMEOUT),
        ?assertMatch({ok, _, [1]}, emqtt:subscribe(C, <<"legacy/topic">>, qos1)),
        case rabbit_ct_helpers:get_config(Config, backend) of
            rabbit_mqtt_retained_msg_store_noop -> ?assertEqual([], collect(C, 100, []));
            _ -> ?assertEqual([{<<"legacy/topic">>, <<"retained">>}], collect(C))
        end
    after
        rpc(Config, 0, sys, resume, [Retainer], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

client_id(Testcase) ->
    <<(atom_to_binary(Testcase))/binary, "-",
      (integer_to_binary(erlang:unique_integer([positive])))/binary>>.

collect(C) ->
    collect(C, ?DELIVERY_TIMEOUT_MS, []).

collect(C, Timeout, Acc) ->
    receive
        {publish, #{client_pid := C, topic := Topic, payload := Payload}} ->
            collect(C, ?NO_DELIVERY_TIMEOUT_MS, [{Topic, Payload} | Acc])
    after Timeout ->
              lists:reverse(Acc)
    end.

collect_qos(C) ->
    collect_qos(C, ?DELIVERY_TIMEOUT_MS, []).

collect_qos(C, Timeout, Acc) ->
    receive
        {publish, #{client_pid := C, payload := Payload, qos := QoS}} ->
            collect_qos(C, ?NO_DELIVERY_TIMEOUT_MS, [{Payload, QoS} | Acc])
    after Timeout ->
              lists:reverse(Acc)
    end.

puback_waits_for_retention(Config) ->
    publish_while_retainer_suspended(Config, false, false).

puback_waits_for_retention_with_subscribers(Config) ->
    publish_while_retainer_suspended(Config, true, false).

puback_waits_for_retained_deletion(Config) ->
    publish_while_retainer_suspended(Config, false, true).

publish_while_retainer_suspended(Config, Subscribe, Delete) ->
    Topic = <<"durability/topic">>,
    C = connect(<<"durable-publisher">>, Config),
    case Delete of
        true -> {ok, _} = emqtt:publish(C, Topic, <<"old">>, [{qos, 1}, {retain, true}]);
        false -> ok
    end,
    case Subscribe of
        true -> {ok, _, _} = emqtt:subscribe(C, Topic, qos1);
        false -> ok
    end,
    Retainer = rpc(Config, 0, rabbit_mqtt_retainer_sup, start_child_for_vhost,
                   [?VHOST], ?RPC_TIMEOUT),
    ok = rpc(Config, 0, sys, suspend, [Retainer], ?RPC_TIMEOUT),
    Payload = case Delete of true -> <<>>; false -> <<"new">> end,
    Parent = self(),
    Tag = make_ref(),
    spawn_link(fun() ->
                       Parent ! {Tag, emqtt:publish(C, Topic, Payload,
                                                  [{qos, 1}, {retain, true}])}
               end),
    try
        ok = rabbit_ct_helpers:await_condition(
               fun() ->
                       {message_queue_len, N} = rpc(Config, 0, erlang, process_info,
                                                    [Retainer, message_queue_len], ?RPC_TIMEOUT),
                       N > 0
               end, 5000),
        receive
            {Tag, Early} -> ct:fail({puback_before_retention, Early})
        after 300 -> ok
        end
    after
        ok = rpc(Config, 0, sys, resume, [Retainer], ?RPC_TIMEOUT)
    end,
    receive
        {Tag, Result} -> ?assertMatch({ok, _}, Result)
    after 10000 -> ct:fail(missing_puback)
    end,
    Stored = retained(Config, Topic),
    case Delete of
        true -> ?assertEqual([], Stored);
        false -> ?assertMatch([{Topic, #mqtt_msg{payload = <<"new">>}}], Stored)
    end,
    ok = emqtt:disconnect(C).

retention_failure_does_not_ack(Config) ->
    retention_failure_does_not_ack(Config, false).

retained_deletion_failure_does_not_ack(Config) ->
    retention_failure_does_not_ack(Config, true).

retention_failure_does_not_ack(Config, Delete) ->
    Mod = rabbit_ct_helpers:get_config(Config, backend),
    Payload = case Delete of true -> <<>>; false -> <<"new">> end,
    ok = rpc(Config, 0, meck, new, [Mod, [passthrough, no_link]], ?RPC_TIMEOUT),
    try
        ok = rpc(Config, 0, meck, expect,
                 [Mod, store_batch, fun(Writes, State) ->
                     {State, [{maps:get(ref, W), {error, disk_full}} || W <- Writes]}
                 end], ?RPC_TIMEOUT),
        assert_retained_publish_rejected(Config, Payload)
    after
        ok = rpc(Config, 0, meck, unload, [Mod], ?RPC_TIMEOUT)
    end.

assert_retained_publish_rejected(Config, Payload) ->
    C = connect(<<"failed-durable-publisher">>, Config),
    Retainer = rpc(Config, 0, rabbit_mqtt_retainer_sup, start_child_for_vhost,
                   [?VHOST], ?RPC_TIMEOUT),
    ?assertMatch({ok, #{reason_code_name := implementation_specific_error}},
                 emqtt:publish(C, <<"durability/failure">>, Payload, [{qos, 1}, {retain, true}])),
    ?assert(rpc(Config, 0, erlang, is_process_alive, [Retainer], ?RPC_TIMEOUT)),
    ok = emqtt:disconnect(C).

acknowledged_zero_expiry_clears_retention(Config) ->
    Topic = <<"durability/expired">>,
    C = connect(<<"zero-expiry-publisher">>, Config),
    {ok, _} = emqtt:publish(C, Topic, <<"old">>, [{qos, 1}, {retain, true}]),
    {ok, _} = emqtt:publish(C, Topic, #{'Message-Expiry-Interval' => 0}, <<"new">>,
                           [{qos, 1}, {retain, true}]),
    ?assertEqual([], retained(Config, Topic)),
    ok = emqtt:disconnect(C).

exact_lookup_failure_disconnects(Config) ->
    lookup_failure_disconnects(Config, lookup, {error, unavailable}).

match_failure_disconnects(Config) ->
    lookup_failure_disconnects(Config, match, {error, unavailable}).

match_exception_disconnects(Config) ->
    lookup_failure_disconnects(Config, match, meck:raise(error, unavailable)).

lookup_failure_disconnects(Config, Function, Result) ->
    with_lookup_failure(Config, Function, Result, fun(C, Monitor) ->
        _ = catch emqtt:subscribe(C, <<"lookup/failure">>, qos1),
        receive
            {'DOWN', Monitor, process, C, {shutdown, {disconnected, 131, _}}} -> ok;
            {'DOWN', Monitor, process, C, Reason} -> ct:fail({unexpected_disconnect, Reason})
        after 5000 -> ct:fail(subscriber_not_disconnected)
        end
    end).

match_failure_keeps_a_qos0_subscription(Config) ->
    with_lookup_failure(Config, match, {error, unavailable}, fun(C, Monitor) ->
        qos0_subscription_survives_replay_failure(Config, C, Monitor, <<"lookup/qos0">>)
    end).

qos0_subscription_survives_replay_failure(Config, C, Monitor, Topic) ->
    Before = metric_count(replays_total, error, metrics_snapshot(Config)),
    {ok, _, [0]} = emqtt:subscribe(C, Topic, qos0),
    rabbit_ct_helpers:eventually(
      ?_assertEqual(Before + 1, metric_count(replays_total, error, metrics_snapshot(Config))), 100, 150),
    ok = emqtt:publish(C, Topic, <<"live">>, qos0),
    receive {publish, #{client_pid := C, payload := <<"live">>}} -> ok
    after 5000 -> ct:fail(live_message_not_received)
    end,
    receive {'DOWN', Monitor, process, C, Reason} -> ct:fail({unexpected_disconnect, Reason})
    after 0 -> ok
    end.

with_lookup_failure(Config, Function, Result, Fun) ->
    Mod = rabbit_ct_helpers:get_config(Config, backend),
    Retainer = rpc(Config, 0, rabbit_mqtt_retainer_sup, start_child_for_vhost,
                   [?VHOST], ?RPC_TIMEOUT),
    ok = rpc(Config, 0, meck, new, [Mod, [passthrough, no_link]], ?RPC_TIMEOUT),
    C = connect(client_id(?FUNCTION_NAME), Config),
    unlink(C),
    Monitor = monitor(process, C),
    try
        Arity = case Function =:= match andalso
                     rpc(Config, 0, erlang, function_exported, [Mod, match, 4], ?RPC_TIMEOUT) of
                    true -> 4;
                    false -> 2
                end,
        ok = rpc(Config, 0, meck, expect, [Mod, Function, Arity, Result], ?RPC_TIMEOUT),
        Fun(C, Monitor),
        ?assert(rpc(Config, 0, erlang, is_process_alive, [Retainer], ?RPC_TIMEOUT))
    after
        demonitor(Monitor, [flush]),
        rpc(Config, 0, meck, unload, [Mod], ?RPC_TIMEOUT),
        case Mod of
            rabbit_mqtt_retained_msg_store_test -> load_test_module(Config, Mod);
            _ -> ok
        end,
        catch emqtt:disconnect(C)
    end.

resubscribe_with_different_qos_replays_every_page(Config) ->
    C = connect(client_id(?FUNCTION_NAME), Config),
    Topics = [<<"pages/", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 5)],
    try
        ok = util:publish_retained_burst(C, [{T, T} || T <- Topics]),
        with_replay_setting(Config, retained_store_test_control, #{page_size => 2}, fun() ->
            lists:foreach(fun(QoS) ->
                {ok, _, [QoS]} = emqtt:subscribe(C, <<"pages/+">>, QoS),
                ?assertEqual([{T, QoS} || T <- Topics], lists:sort(collect_qos(C)))
            end, [0, 1, 0])
        end)
    after emqtt:disconnect(C) end.

slow_page_does_not_block_unsubscribe(Config) ->
    cancel_slow_page(Config, unsubscribe).

resubscribe_cancels_a_slow_page(Config) ->
    cancel_slow_page(Config, resubscribe).

resubscribe_with_the_same_options_restarts_replay(Config) ->
    retain(Config, <<"slow/a">>, <<"a">>),
    retain(Config, <<"slow/b">>, <<"b">>),
    C = connect(client_id(?FUNCTION_NAME), Config),
    Tag = make_ref(),
    Gate = rpc(Config, 0, erlang, spawn, [rabbit_mqtt_retained_msg_store_test, gate, [Tag]], ?RPC_TIMEOUT),
    Control = #{observer => self(), tag => Tag, page_size => 1, gate_first => true, gate => Gate},
    ok = rpc(Config, 0, application, set_env,
             [rabbitmq_mqtt, retained_store_test_control, Control], ?RPC_TIMEOUT),
    try
        {ok, _, [1]} = emqtt:subscribe(C, <<"slow/+">>, qos1),
        receive {Tag, {page, start, Gate}} -> ok
        after 5000 -> ct:fail(first_page_not_started)
        end,
        ok = rpc(Config, 0, application, unset_env,
                 [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        {ok, _, [1]} = emqtt:subscribe(C, <<"slow/+">>, qos1),
        rpc(Config, 0, erlang, send, [Gate, {Tag, continue}], ?RPC_TIMEOUT),
        ?assertEqual([{<<"slow/a">>, <<"a">>}, {<<"slow/b">>, <<"b">>}], collect(C))
    after
        rpc(Config, 0, erlang, send, [Gate, {Tag, continue}], ?RPC_TIMEOUT),
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

disconnect_cancels_a_slow_page(Config) ->
    cancel_slow_page(Config, disconnect).

cancel_slow_page(Config, Action) ->
    retain(Config, <<"slow/a">>, <<"a">>),
    retain(Config, <<"slow/b">>, <<"b">>),
    C = connect(client_id(Action), Config),
    Tag = make_ref(),
    Gate = rpc(Config, 0, erlang, spawn, [rabbit_mqtt_retained_msg_store_test, gate, [Tag]], ?RPC_TIMEOUT),
    Control = #{observer => self(), tag => Tag, page_size => 1, gate_first => true, gate => Gate},
    ok = rpc(Config, 0, application, set_env,
             [rabbitmq_mqtt, retained_store_test_control, Control], ?RPC_TIMEOUT),
    try
        {ok, _, [1]} = emqtt:subscribe(C, <<"slow/+">>, qos1),
        receive {Tag, {page, start, Gate}} -> ok
        after 5000 -> ct:fail(first_page_not_started)
        end,
        ?assertEqual(pong, emqtt:ping(C)),
        case Action of
            unsubscribe -> {ok, _, _} = emqtt:unsubscribe(C, <<"slow/+">>);
            resubscribe -> {ok, _, [0]} = emqtt:subscribe(C, [{<<"slow/+">>, [{qos, 0}, {rh, 2}]}]);
            disconnect -> ok = emqtt:disconnect(C)
        end,
        rabbit_ct_helpers:eventually(
          ?_assertMatch(#{active_fetches := 0, active_read_workers := 0}, retainer_info(Config)),
          10, 100),
        ?assertEqual([], collect(C, ?NO_DELIVERY_TIMEOUT_MS, [])),
        case Action of
            A when A =:= unsubscribe; A =:= resubscribe ->
                ok = rpc(Config, 0, application, unset_env,
                         [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
                {ok, _, [1]} = emqtt:subscribe(C, <<"slow/+">>, qos1),
                ?assertEqual([{<<"slow/a">>, <<"a">>}, {<<"slow/b">>, <<"b">>}], collect(C));
            disconnect -> ok
        end
    after
        rpc(Config, 0, erlang, send, [Gate, {Tag, continue}], ?RPC_TIMEOUT),
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

subscribe_async(C, Filter, Qos) ->
    Parent = self(),
    Ref = make_ref(),
    spawn_link(fun() ->
        Result = try emqtt:subscribe(C, Filter, Qos)
                 catch exit:Reason -> {error, Reason}
                 end,
        Parent ! {Ref, Result}
    end),
    Ref.

default_replay_limit_and_infinity(Config) ->
    ?assertEqual({ok, 10000}, rpc(Config, 0, application, get_env,
                                [rabbitmq_mqtt, retained_message_store_replay_limit], ?RPC_TIMEOUT)),
    Entries = [begin
                   Topic = <<"limit/", (integer_to_binary(N))/binary>>,
                   {Topic, #mqtt_msg{retain = true, qos = 1, topic = Topic, payload = Topic, props = #{}}}
               end || N <- lists:seq(1, 10001)],
    seed_retained(Config, Entries),
    C = connect(client_id(?FUNCTION_NAME), Config),
    try
        Expected = lists:sort([{T, T} || {T, _} <- Entries]),
        {ok, _, [1]} = emqtt:subscribe(C, <<"limit/#">>, qos1),
        ?assertEqual(lists:sublist(Expected, 10000), collect(C)),
        with_replay_limit(Config, infinity, fun() ->
            {ok, _, [1]} = emqtt:subscribe(C, <<"limit/#">>, qos1),
            ?assertEqual(Expected, collect(C))
        end)
    after catch emqtt:disconnect(C) end.

replay_limit_is_per_filter_across_pages(Config) ->
    Entries = [begin
                   Topic = <<"limit/", Prefix/binary, "/", (integer_to_binary(N))/binary>>,
                   {Topic, #mqtt_msg{retain = true, qos = 1, topic = Topic, payload = Topic, props = #{}}}
               end || Prefix <- [<<"a">>, <<"b">>], N <- lists:seq(1, 8)],
    ExpiredTopic = <<"limit/a/0">>,
    Now = rpc(Config, 0, os, system_time, [second], ?RPC_TIMEOUT),
    Expired = #mqtt_msg{retain = true, qos = 1, topic = ExpiredTopic, payload = <<"expired">>,
                        timestamp = Now - 10, props = #{'Message-Expiry-Interval' => 1}},
    seed_retained(Config, [{ExpiredTopic, Expired} | Entries]),
    with_replay_limit(Config, 3, fun() ->
        lists:foreach(fun(Qos) ->
            C = connect(client_id(?FUNCTION_NAME), Config),
            Tag = make_ref(),
            ok = rpc(Config, 0, application, set_env,
                     [rabbitmq_mqtt, retained_store_test_control,
                      #{observer => self(), tag => Tag, page_size => 2}], ?RPC_TIMEOUT),
            try
                {ok, _, [Qos, Qos]} = emqtt:subscribe(C, [{<<"limit/a/+">>, [{qos, Qos}]},
                                                         {<<"limit/b/+">>, [{qos, Qos}]}]),
                Expected = [{T, T} || Prefix <- [<<"a">>, <<"b">>], N <- lists:seq(1, 3),
                                     T <- [<<"limit/", Prefix/binary, "/", (integer_to_binary(N))/binary>>]],
                ?assertEqual(Expected, collect(C)),
                ?assertMatch(#{active_fetches := 0}, retainer_info(Config)),
                {ok, _, [Qos]} = emqtt:subscribe(C, <<"limit/a/+">>, Qos),
                ?assertEqual(lists:sublist(Expected, 3), collect(C)),
                assert_live(Config, C, <<"limit/a/8">>)
            after
                rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
                catch emqtt:disconnect(C)
            end
        end, [0, 1])
    end).

zero_replay_limit_preserves_live_subscriptions(Config) ->
    retain(Config, <<"zero/a">>, <<"retained">>),
    with_replay_limit(Config, 0, fun() ->
        C = connect(client_id(?FUNCTION_NAME), Config),
        try
            {ok, _, [1, 1]} = emqtt:subscribe(C, [{<<"zero/#">>, [{qos, 1}]},
                                                 {<<"zero/a">>, [{qos, 1}]}]),
            ?assertEqual([], collect(C, ?NO_DELIVERY_TIMEOUT_MS, [])),
            assert_live(Config, C, <<"zero/a">>)
        after catch emqtt:disconnect(C) end
    end).

seed_retained(Config, Entries) ->
    Tab = rpc(Config, 0, rabbit_mqtt_util, vhost_name_to_table_name, [?VHOST], ?RPC_TIMEOUT),
    true = rpc(Config, 0, ets, insert, [Tab, Entries], ?RPC_TIMEOUT),
    ok.

qos1_replay_does_not_wait_for_acknowledgements(Config) ->
    ClientId = client_id(?FUNCTION_NAME),
    C = connect(ClientId, Config, [{properties, #{'Receive-Maximum' => 1}}, {auto_ack, never}]),
    Topics = [<<"bounded/", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 2049)],
    try
        lists:foreach(fun(T) ->
            {ok, _} = emqtt:publish(C, T, T, [{qos, 1}, {retain, true}])
        end, Topics),
        {ok, _, [1]} = emqtt:subscribe(C, <<"bounded/+">>, qos1),
        {FirstTopic, PacketId} = receive
            {publish, #{client_pid := C, topic := T, packet_id := P}} -> {T, P}
        after 5000 -> ct:fail(first_message_not_delivered)
        end,
        QName = rabbit_misc:r(?VHOST, queue, <<"mqtt-subscription-", ClientId/binary, "qos1">>),
        {ok, Q} = rpc(Config, 0, rabbit_amqqueue, lookup, [QName], ?RPC_TIMEOUT),
        rabbit_ct_helpers:eventually(?_assertMatch({ok, 2048, _},
            rpc(Config, 0, rabbit_queue_type, stat, [Q], ?RPC_TIMEOUT))),
        ?assertEqual(pong, emqtt:ping(C)),
        emqtt:puback(C, PacketId),
        Received = ack_retained(C, length(Topics) - 1, [FirstTopic]),
        ?assertEqual(lists:sort(Topics), lists:sort(Received))
    after
        catch emqtt:disconnect(C)
    end.

live_backlog_does_not_block_replay(Config) ->
    ClientId = client_id(?FUNCTION_NAME),
    C = connect(ClientId, Config, [{properties, #{'Receive-Maximum' => 1}}, {auto_ack, never}]),
    Publisher = connect(client_id(publisher), Config),
    Tag = make_ref(),
    try
        {ok, _, [1]} = emqtt:subscribe(C, [{<<"busy/#">>, [{qos, 1}, {rh, 2}]}]),
        lists:foreach(fun(N) ->
            Topic = <<"busy/retained/", (integer_to_binary(N))/binary>>,
            {ok, _} = emqtt:publish(Publisher, Topic, <<"value">>, [{qos, 1}, {retain, true}])
        end, lists:seq(1, 2049)),
        FirstId = receive
            {publish, #{client_pid := C, packet_id := PacketId, retain := false}} -> PacketId
        after 5000 -> ct:fail(live_message_not_delivered)
        end,
        ok = rpc(Config, 0, application, set_env,
                 [rabbitmq_mqtt, retained_store_test_control, #{observer => self(), tag => Tag}], ?RPC_TIMEOUT),
        {ok, _, [1]} = emqtt:subscribe(C, <<"busy/#">>, qos1),
        receive {Tag, {page, start, _}} -> ok
        after 5000 -> ct:fail(live_backlog_blocked_replay)
        end,
        ?assertEqual(pong, emqtt:ping(C)),
        emqtt:puback(C, FirstId),
        _ = ack_retained(C, 2048, []),
        Retained = ack_retained(C, 2049, []),
        ?assertEqual(2049, length(lists:usort(Retained)))
    after
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C),
        catch emqtt:disconnect(Publisher)
    end.

classic_queue_priorities_are_declared(Config) ->
    try
        lists:foreach(
          fun({Priorities, Type, Session, Expected}) ->
                  ok = rpc(Config, 0, application, set_env,
                           [rabbitmq_mqtt, classic_queue_priorities, Priorities], ?RPC_TIMEOUT),
                  ok = rpc(Config, 0, application, set_env,
                           [rabbitmq_mqtt, durable_queue_type, Type], ?RPC_TIMEOUT),
                  ?assertEqual({Priorities, Type, Session, Expected},
                               {Priorities, Type, Session, max_priorities(Config, Session)})
          end,
          [{true, classic, clean, #{0 => false, 1 => true}},
           {true, classic, persistent, #{0 => true, 1 => true}},
           {true, quorum, persistent, #{0 => true, 1 => false}},
           {false, classic, clean, #{0 => false, 1 => false}},
           {false, classic, persistent, #{0 => false, 1 => false}}])
    after
        rpc(Config, 0, application, set_env, [rabbitmq_mqtt, classic_queue_priorities, false], ?RPC_TIMEOUT),
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, durable_queue_type], ?RPC_TIMEOUT)
    end.

max_priorities(Config, Session) ->
    ClientId = client_id(?FUNCTION_NAME),
    Props = case Session of
                clean -> #{};
                persistent -> #{'Session-Expiry-Interval' => 60}
            end,
    C = connect(ClientId, Config, [{properties, Props}]),
    {ok, _, [0, 1]} = emqtt:subscribe(C, [{<<"priorities/0">>, [{qos, 0}]}, {<<"priorities/1">>, [{qos, 1}]}]),
    Result = maps:from_list(
               [begin
                    QName = rabbit_misc:r(?VHOST, queue, <<"mqtt-subscription-", ClientId/binary, "qos",
                                                          (integer_to_binary(QoS))/binary>>),
                    case rpc(Config, 0, rabbit_amqqueue, lookup, [QName], ?RPC_TIMEOUT) of
                        {ok, Q} ->
                            Args = rpc(Config, 0, amqqueue, get_arguments, [Q], ?RPC_TIMEOUT),
                            {QoS, lists:member({<<"x-max-priority">>, byte, 1}, Args)};
                        {error, not_found} when QoS =:= 0, Session =:= clean ->
                            {QoS, false}
                    end
                end || QoS <- [0, 1]]),
    ok = emqtt:disconnect(C),
    ok = emqtt:disconnect(connect(ClientId, Config, [{clean_start, true}])),
    Result.

replayed_messages_overtake_queued_live_messages(Config) ->
    lists:foreach(fun({Type, Priorities, Expected}) ->
                          replayed_messages_overtake_queued_live_messages(Config, Type, Priorities, Expected)
                  end,
                  [{quorum, false, [{<<"old">>, true}, {<<"new">>, false}]},
                   {classic, true, [{<<"old">>, true}, {<<"new">>, false}]},
                   {classic, false, [{<<"new">>, false}, {<<"old">>, true}]}]).

replayed_messages_overtake_queued_live_messages(Config, QueueType, Priorities, Expected) ->
    Suffix = <<(atom_to_binary(QueueType))/binary, "/", (atom_to_binary(Priorities))/binary>>,
    Topic = <<"overtake/", Suffix/binary, "/a">>,
    Block = <<"overtake-block/", Suffix/binary>>,
    retain(Config, Topic, <<"old">>),
    ClientId = client_id(?FUNCTION_NAME),
    ok = rpc(Config, 0, application, set_env, [rabbitmq_mqtt, durable_queue_type, QueueType], ?RPC_TIMEOUT),
    ok = rpc(Config, 0, application, set_env, [rabbitmq_mqtt, classic_queue_priorities, Priorities], ?RPC_TIMEOUT),
    C = connect(ClientId, Config, [{auto_ack, never},
                                   {properties, #{'Session-Expiry-Interval' => 60, 'Receive-Maximum' => 1}}]),
    Publisher = connect(client_id(publisher), Config),
    QName = rabbit_misc:r(?VHOST, queue, <<"mqtt-subscription-", ClientId/binary, "qos1">>),
    {Tag, Gate} = spawn_gate(Config),
    try
        {ok, _, [1]} = emqtt:subscribe(C, Block, qos1),
        {ok, Q} = rpc(Config, 0, rabbit_amqqueue, lookup, [QName], ?RPC_TIMEOUT),
        {ok, _} = emqtt:publish(Publisher, Block, <<"block">>, qos1),
        BlockId = receive {publish, #{client_pid := C, topic := Block, packet_id := P1}} -> P1
                  after 5000 -> ct:fail(block_not_delivered)
                  end,
        close_gate(Config, Tag, Gate),
        {ok, _, [1]} = emqtt:subscribe(C, <<"overtake/", Suffix/binary, "/+">>, qos1),
        receive {Tag, {page, start, Gate}} -> ok after 5000 -> ct:fail(first_page_not_started) end,
        ok = emqtt:publish(Publisher, Topic, <<"new">>, qos0),
        rabbit_ct_helpers:eventually(?_assertMatch({ok, 1, _},
            rpc(Config, 0, rabbit_queue_type, stat, [Q], ?RPC_TIMEOUT)), 100, 100),
        open_gate(Config, Tag, Gate),
        rabbit_ct_helpers:eventually(?_assertMatch({ok, 2, _},
            rpc(Config, 0, rabbit_queue_type, stat, [Q], ?RPC_TIMEOUT)), 100, 100),
        emqtt:puback(C, BlockId),
        Received = [receive {publish, #{client_pid := C, topic := Topic, payload := Payload,
                                        retain := Retain, packet_id := Id}} ->
                                _ = [emqtt:puback(C, Id) || is_integer(Id)],
                                {Payload, Retain}
                    after 5000 -> ct:fail({missing, N})
                    end || N <- [1, 2]],
        ?assertEqual({QueueType, Priorities, Expected}, {QueueType, Priorities, Received})
    after
        open_gate(Config, Tag, Gate),
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, durable_queue_type], ?RPC_TIMEOUT),
        rpc(Config, 0, application, set_env, [rabbitmq_mqtt, classic_queue_priorities, false], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C),
        catch emqtt:disconnect(Publisher),
        ok = emqtt:disconnect(connect(ClientId, Config, [{clean_start, true}]))
    end.

spawn_gate(Config) ->
    Tag = make_ref(),
    {Tag, rpc(Config, 0, erlang, spawn, [rabbit_mqtt_retained_msg_store_test, gate, [Tag]], ?RPC_TIMEOUT)}.

close_gate(Config, Tag, Gate) ->
    ok = rpc(Config, 0, application, set_env,
             [rabbitmq_mqtt, retained_store_test_control,
              #{observer => self(), tag => Tag, gate_first => true, gate => Gate}], ?RPC_TIMEOUT).

open_gate(Config, Tag, Gate) ->
    rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
    rpc(Config, 0, erlang, send, [Gate, {Tag, continue}], ?RPC_TIMEOUT).

qos1_replay_survives_queued_expiry(Config) ->
    ClientId = client_id(?FUNCTION_NAME),
    C = connect(ClientId, Config, [{properties, #{'Receive-Maximum' => 1}}, {auto_ack, never}]),
    Tag = make_ref(),
    try
        Tab = rpc(Config, 0, rabbit_mqtt_util, vhost_name_to_table_name, [?VHOST], ?RPC_TIMEOUT),
        Now = rpc(Config, 0, os, system_time, [second], ?RPC_TIMEOUT),
        Entries = [begin
                       T = <<"expiry/a/", (integer_to_binary(N))/binary>>,
                       {T, #mqtt_msg{retain = true, qos = 1, topic = T, payload = <<"expire">>,
                                     timestamp = Now, props = #{'Message-Expiry-Interval' => 3}}}
                   end || N <- lists:seq(1, 2049)],
        Last = <<"expiry/z">>,
        true = rpc(Config, 0, ets, insert,
                   [Tab, [{Last, #mqtt_msg{retain = true, qos = 1, topic = Last,
                                          payload = <<"last">>, props = #{}}} | Entries]], ?RPC_TIMEOUT),
        ok = rpc(Config, 0, application, set_env,
                 [rabbitmq_mqtt, retained_store_test_control, #{observer => self(), tag => Tag}], ?RPC_TIMEOUT),
        {ok, _, [1]} = emqtt:subscribe(C, <<"expiry/#">>, qos1),
        PacketId = receive
            {publish, #{client_pid := C, packet_id := P}} -> P
        after 5000 -> ct:fail(first_message_not_delivered)
        end,
        receive {Tag, {page, {continue, _}, _}} -> ok
        after 5000 -> ct:fail(expired_messages_blocked_replay)
        end,
        QName = rabbit_misc:r(?VHOST, queue, <<"mqtt-subscription-", ClientId/binary, "qos1">>),
        {ok, Q} = rpc(Config, 0, rabbit_amqqueue, lookup, [QName], ?RPC_TIMEOUT),
        rabbit_ct_helpers:eventually(?_assertMatch({ok, 1, _},
            rpc(Config, 0, rabbit_queue_type, stat, [Q], ?RPC_TIMEOUT)), 100, 100),
        ?assertEqual(pong, emqtt:ping(C)),
        emqtt:puback(C, PacketId),
        ?assertEqual([Last], ack_retained(C, 1, []))
    after
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

oversized_replay_messages_do_not_stall(Config) ->
    C = connect(client_id(?FUNCTION_NAME), Config, [{properties, #{'Maximum-Packet-Size' => 128}}]),
    try
        Tab = rpc(Config, 0, rabbit_mqtt_util, vhost_name_to_table_name, [?VHOST], ?RPC_TIMEOUT),
        Entries = [begin
                       T = <<"oversized/a/", (integer_to_binary(N))/binary>>,
                       {T, #mqtt_msg{retain = true, qos = 1, topic = T,
                                     payload = binary:copy(<<"x">>, 256), props = #{}}}
                   end || N <- lists:seq(1, 2049)],
        Last = <<"oversized/z">>,
        true = rpc(Config, 0, ets, insert,
                   [Tab, [{Last, #mqtt_msg{retain = true, qos = 1, topic = Last,
                                          payload = <<"last">>, props = #{}}} | Entries]], ?RPC_TIMEOUT),
        {ok, _, [1]} = emqtt:subscribe(C, <<"oversized/#">>, qos1),
        ?assertEqual([{Last, <<"last">>}], collect(C))
    after catch emqtt:disconnect(C) end.

qos0_replay_releases_credit(Config) ->
    lists:foreach(fun({QoS, Options}) ->
        C = connect(client_id(?FUNCTION_NAME), Config, Options),
        try
            Tab = rpc(Config, 0, rabbit_mqtt_util, vhost_name_to_table_name, [?VHOST], ?RPC_TIMEOUT),
            Entries = [begin
                           T = <<"qos0/", (integer_to_binary(N))/binary>>,
                           {T, #mqtt_msg{retain = true, qos = 0, topic = T, payload = T, props = #{}}}
                       end || N <- lists:seq(1, 2049)],
            true = rpc(Config, 0, ets, insert, [Tab, Entries], ?RPC_TIMEOUT),
            {ok, _, [QoS]} = emqtt:subscribe(C, <<"qos0/#">>, QoS),
            Expected = lists:sort([{T, T} || {T, _} <- Entries]),
            ?assertEqual(Expected, collect(C))
        after catch emqtt:disconnect(C) end
    end, [{0, []}, {0, non_clean_sess_opts()}, {1, [{auto_ack, never}]}]).

replay_queue_delivery_failure(Config) ->
    assert_replay_delivery_failure(Config, [], rabbit_queue_type, deliver, 4, {error, unavailable}).

%% QoS 0 subscriptions of clean sessions have no queue record.
replay_queue_missing(Config) ->
    assert_replay_delivery_failure(Config, non_clean_sess_opts(), rabbit_db_queue, get_targets, 1, []).

assert_replay_delivery_failure(Config, QoS0Opts, Mod, Fun, Arity, Result) ->
    Topic = <<"delivery/failure">>,
    seed_retained(Config, [{Topic, #mqtt_msg{retain = true, qos = 1, topic = Topic, payload = Topic, props = #{}}}]),
    C0 = connect(client_id(?FUNCTION_NAME), Config, QoS0Opts),
    unlink(C0),
    C1 = connect(client_id(?FUNCTION_NAME), Config),
    unlink(C1),
    Monitor = monitor(process, C1),
    Before = metrics_snapshot(Config),
    ok = rpc(Config, 0, meck, new, [Mod, [passthrough, no_link]], ?RPC_TIMEOUT),
    try
        ok = rpc(Config, 0, meck, expect, [Mod, Fun, Arity, Result], ?RPC_TIMEOUT),
        {ok, _, [0]} = emqtt:subscribe(C0, Topic, qos0),
        {ok, _, [1]} = emqtt:subscribe(C1, Topic, qos1),
        receive {'DOWN', Monitor, process, C1, {shutdown, {disconnected, 131, _}}} -> ok
        after 5000 -> ct:fail(subscriber_not_disconnected)
        end,
        rabbit_ct_helpers:eventually(
          ?_assertEqual(metric_count(replays_total, error, Before) + 2,
                        metric_count(replays_total, error, metrics_snapshot(Config))), 100, 50),
        ?assertEqual(pong, emqtt:ping(C0)),
        ?assertEqual(metric_count(replay_messages_total, none, Before),
                     metric_count(replay_messages_total, none, metrics_snapshot(Config)))
    after
        demonitor(Monitor, [flush]),
        rpc(Config, 0, meck, unload, [Mod], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C0),
        catch emqtt:disconnect(C1)
    end.

rejected_replay_messages_do_not_stall(Config) ->
    ClientId = client_id(?FUNCTION_NAME),
    Policy = <<"replay-reject-publish">>,
    QNameBin = <<"mqtt-subscription-", ClientId/binary, "qos1">>,
    ok = rabbit_ct_broker_helpers:set_policy(Config, 0, Policy, QNameBin, <<"queues">>,
             [{<<"max-length">>, 1}, {<<"overflow">>, <<"reject-publish">>}]),
    C = connect(ClientId, Config, [{properties, #{'Receive-Maximum' => 1}}, {auto_ack, never}]),
    Tag = make_ref(),
    try
        Tab = rpc(Config, 0, rabbit_mqtt_util, vhost_name_to_table_name, [?VHOST], ?RPC_TIMEOUT),
        Entries = [begin
                       T = <<"rejected/", (integer_to_binary(N))/binary>>,
                       {T, #mqtt_msg{retain = true, qos = 1, topic = T, payload = T, props = #{}}}
                   end || N <- lists:seq(1, 2049)],
        true = rpc(Config, 0, ets, insert, [Tab, Entries], ?RPC_TIMEOUT),
        ok = rpc(Config, 0, application, set_env,
                 [rabbitmq_mqtt, retained_store_test_control,
                  #{observer => self(), tag => Tag, page_size => 1}], ?RPC_TIMEOUT),
        {ok, _, [1]} = emqtt:subscribe(C, <<"rejected/#">>, qos1),
        [_, {BeforeLast, _} | _] = lists:reverse(lists:sort(Entries)),
        receive {Tag, {page, {continue, BeforeLast}, _}} -> ok
        after 10000 -> ct:fail(rejected_messages_blocked_replay)
        end,
        ?assertEqual(pong, emqtt:ping(C))
    after
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C),
        rabbit_ct_broker_helpers:clear_policy(Config, 0, Policy)
    end.

ack_retained(_C, 0, Topics) -> Topics;
ack_retained(C, Remaining, Topics) ->
    receive
        {publish, #{client_pid := C, topic := Topic, packet_id := PacketId}} ->
            emqtt:puback(C, PacketId),
            ack_retained(C, Remaining - 1, [Topic | Topics])
    after 5000 -> ct:fail({replay_not_resumed, Remaining})
    end.

a_later_page_failure_disconnects(Config) ->
    Msg = #mqtt_msg{retain = true, qos = 1, topic = <<"lookup/failure">>, payload = <<"first">>, props = #{}},
    Result = meck:seq([{ok, [{<<"lookup/failure">>, Msg}], {continue, next}}, {error, unavailable}]),
    lookup_failure_disconnects(Config, match, Result).

replay_pauses_for_resource_alarms(Config) ->
    paused_traversal(Config, memory, false),
    paused_traversal(Config, disk, false).

unsubscribe_cancels_a_paused_traversal(Config) ->
    paused_traversal(Config, memory, true).

paused_traversal(Config, Source, Unsubscribe) ->
    retain(Config, <<"paused/a">>, <<"a">>),
    retain(Config, <<"paused/b">>, <<"b">>),
    ClientId = client_id(Source),
    C = connect(ClientId, Config),
    Scope = rpc(Config, 0, persistent_term, get, [pg_scope_rabbitmq_mqtt_clientid], ?RPC_TIMEOUT),
    [Reader] = rpc(Config, 0, pg, get_members, [Scope, {?VHOST, ClientId}], ?RPC_TIMEOUT),
    Tag = make_ref(),
    Gate = rpc(Config, 0, erlang, spawn, [rabbit_mqtt_retained_msg_store_test, gate, [Tag]], ?RPC_TIMEOUT),
    Control = #{observer => self(), tag => Tag, page_size => 1, gate_first => true, gate => Gate},
    ok = rpc(Config, 0, application, set_env,
             [rabbitmq_mqtt, retained_store_test_control, Control], ?RPC_TIMEOUT),
    try
        {ok, _, [1]} = emqtt:subscribe(C, <<"paused/+">>, qos1),
        receive {Tag, {page, start, Gate}} -> ok after 5000 -> ct:fail(first_page_not_started) end,
        rpc(Config, 0, erlang, send, [Reader, {conserve_resources, Source, true}], ?RPC_TIMEOUT),
        ?assertEqual(pong, emqtt:ping(C)),
        rpc(Config, 0, erlang, send, [Gate, {Tag, continue}], ?RPC_TIMEOUT),
        AfterAlarm = case Source of
            memory ->
                receive {publish, #{client_pid := C, topic := <<"paused/a">>, payload := <<"a">>}} -> ok
                after 5000 -> ct:fail(buffered_page_not_delivered)
                end,
                [{<<"paused/b">>, <<"b">>}];
            disk ->
                receive {publish, #{client_pid := C}} -> ct:fail(delivery_during_disk_alarm)
                after 300 -> ok
                end,
                [{<<"paused/a">>, <<"a">>}, {<<"paused/b">>, <<"b">>}]
        end,
        receive {Tag, {page, _, _}} -> ct:fail(replay_during_resource_alarm) after 300 -> ok end,
        case Unsubscribe of
            true ->
                {ok, _, _} = emqtt:unsubscribe(C, <<"paused/+">>);
            false -> ok
        end,
        rpc(Config, 0, erlang, send, [Reader, {conserve_resources, Source, false}], ?RPC_TIMEOUT),
        case Unsubscribe of
            true ->
                ?assertEqual(pong, emqtt:ping(C)),
                receive {publish, #{client_pid := C}} -> ct:fail(replay_after_cancellation)
                after 300 -> ok
                end;
            false ->
                ?assertEqual(AfterAlarm, collect(C))
        end
    after
        rpc(Config, 0, erlang, send, [Gate, {Tag, continue}], ?RPC_TIMEOUT),
        rpc(Config, 0, erlang, send, [Reader, {conserve_resources, Source, false}], ?RPC_TIMEOUT),
        rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, retained_store_test_control], ?RPC_TIMEOUT),
        catch emqtt:disconnect(C)
    end.

assert_live(Config, C, Topic) ->
    retain(Config, Topic, <<"live">>),
    receive {publish, #{client_pid := C, topic := Topic, payload := <<"live">>, retain := false}} -> ok
    after 5000 -> ct:fail(live_subscription_stopped)
    end.

with_replay_limit(Config, Limit, Fun) ->
    with_replay_setting(Config, retained_message_store_replay_limit, Limit, Fun).

with_replay_setting(Config, Key, Value, Fun) ->
    Previous = rpc(Config, 0, application, get_env, [rabbitmq_mqtt, Key], ?RPC_TIMEOUT),
    ok = rpc(Config, 0, application, set_env, [rabbitmq_mqtt, Key, Value], ?RPC_TIMEOUT),
    try Fun()
    after
        case Previous of
            undefined -> rpc(Config, 0, application, unset_env, [rabbitmq_mqtt, Key], ?RPC_TIMEOUT);
            {ok, PreviousValue} -> rpc(Config, 0, application, set_env, [rabbitmq_mqtt, Key, PreviousValue], ?RPC_TIMEOUT)
        end
    end.

store_start_failure_does_not_refuse_connect(Config) ->
    with_store_start_failure(Config, fun() ->
        C = connect(client_id(?FUNCTION_NAME), Config),
        try
            ?assertMatch({ok, _}, emqtt:publish(C, <<"a">>, <<"value">>, [{qos, 1}])),
            ?assertEqual(pong, emqtt:ping(C))
        after emqtt:disconnect(C) end
    end).

%% The replay waits for the retainer's next attempt to start the store, at most five
%% seconds later.
store_start_failure_disconnects_replay(Config) ->
    with_store_start_failure(Config, fun() ->
        C = connect(client_id(?FUNCTION_NAME), Config),
        unlink(C),
        Monitor = monitor(process, C),
        {ok, _, [1]} = emqtt:subscribe(C, <<"a">>, qos1),
        receive {'DOWN', Monitor, process, C, Early} -> ct:fail({disconnected_at_once, Early})
        after 1000 -> ok
        end,
        receive
            {'DOWN', Monitor, process, C, {shutdown, {disconnected, 131, _}}} -> ok;
            {'DOWN', Monitor, process, C, Reason} -> ct:fail({unexpected_disconnect, Reason})
        after 10000 -> ct:fail(connection_not_disconnected)
        end
    end).

store_start_failure_keeps_a_qos0_subscription(Config) ->
    with_store_start_failure(Config, fun() ->
        C = connect(client_id(?FUNCTION_NAME), Config),
        unlink(C),
        Monitor = monitor(process, C),
        try qos0_subscription_survives_replay_failure(Config, C, Monitor, <<"a">>)
        after
            demonitor(Monitor, [flush]),
            catch emqtt:disconnect(C)
        end
    end).

requests_wait_for_the_next_store_start(Config) ->
    retain(Config, <<"waiting/a">>, <<"old">>),
    Mod = rabbit_mqtt_retained_msg_store_dets,
    ok = rpc(Config, 0, meck, new, [Mod, [passthrough, no_link]], ?RPC_TIMEOUT),
    C = try
        ok = rpc(Config, 0, meck, expect, [Mod, recover, 2, meck:raise(error, unreadable)], ?RPC_TIMEOUT),
        ok = rpc(Config, 0, meck, expect, [Mod, new, 2, meck:raise(error, unreadable)], ?RPC_TIMEOUT),
        Retainer = rpc(Config, 0, rabbit_mqtt_retainer, whereis, [?VHOST], ?RPC_TIMEOUT),
        true = rpc(Config, 0, erlang, exit, [Retainer, kill], ?RPC_TIMEOUT),
        rabbit_ct_helpers:eventually(?_assertMatch(#{store_available := false}, retainer_info(Config)), 100, 50),
        Client = connect(client_id(?FUNCTION_NAME), Config),
        {ok, _, [1]} = emqtt:subscribe(Client, <<"waiting/a">>, qos1),
        Parent = self(),
        spawn_link(fun() ->
            Parent ! {published, emqtt:publish(Client, <<"waiting/b">>, <<"new">>, [{retain, true}, {qos, 1}])}
        end),
        receive {published, Early} -> ct:fail({published_without_a_store, Early})
        after 500 -> ok
        end,
        Client
    after
        ok = rpc(Config, 0, meck, unload, [Mod], ?RPC_TIMEOUT)
    end,
    try
        ?assertEqual([{<<"waiting/a">>, <<"old">>}], collect(C, 10000, [])),
        receive {published, Result} -> ?assertMatch({ok, #{reason_code := 0}}, Result)
        after 10000 -> ct:fail(publish_not_acknowledged)
        end,
        ?assertMatch(#{store_available := true}, retainer_info(Config)),
        ?assertEqual(pong, emqtt:ping(C))
    after emqtt:disconnect(C) end.

store_start_failure_fails_retained_publishes(Config) ->
    with_store_start_failure(Config, fun() ->
        C = connect(client_id(?FUNCTION_NAME), Config),
        try
            ?assertMatch({ok, #{reason_code_name := implementation_specific_error}},
                         emqtt:publish(C, <<"a">>, <<"value">>, [{retain, true}, {qos, 1}])),
            ok = emqtt:publish(C, <<"a">>, <<"value">>, [{retain, true}, {qos, 0}]),
            ?assertEqual(pong, emqtt:ping(C))
        after emqtt:disconnect(C) end
    end).

store_start_is_retried_by_the_retainer(Config) ->
    Supervisor = rpc(Config, 0, erlang, whereis, [rabbit_mqtt_retainer_sup], ?RPC_TIMEOUT),
    Opens = fun() -> rpc(Config, 0, meck, num_calls, [rabbit_mqtt_retained_msg_store_dets, recover, '_'],
                         ?RPC_TIMEOUT) end,
    Retainer = with_store_start_failure(Config, fun() ->
        Retainer = rpc(Config, 0, rabbit_mqtt_retainer, whereis, [?VHOST], ?RPC_TIMEOUT),
        Before = Opens(),
        rabbit_ct_helpers:eventually(?_assert(Opens() > Before), 500, 30),
        ?assertEqual(Retainer, rpc(Config, 0, rabbit_mqtt_retainer, whereis, [?VHOST], ?RPC_TIMEOUT)),
        Retainer
    end),
    ?assertEqual(Retainer, rpc(Config, 0, rabbit_mqtt_retainer, whereis, [?VHOST], ?RPC_TIMEOUT)),
    ?assertEqual(Supervisor, rpc(Config, 0, erlang, whereis, [rabbit_mqtt_retainer_sup], ?RPC_TIMEOUT)),
    retain(Config, <<"retried/a">>, <<"value">>),
    C = connect(client_id(?FUNCTION_NAME), Config),
    try
        {ok, _, [1]} = emqtt:subscribe(C, <<"retried/a">>, qos1),
        ?assertEqual([{<<"retried/a">>, <<"value">>}], collect(C))
    after emqtt:disconnect(C) end.

retained_supervisor_restart_keeps_connections(Config) ->
    C = connect(client_id(?FUNCTION_NAME), Config),
    Supervisor = rpc(Config, 0, erlang, whereis, [rabbit_mqtt_retainer_sup], ?RPC_TIMEOUT),
    ok = rpc(Config, 0, gen_server, stop, [Supervisor, shutdown, 30_000], ?RPC_TIMEOUT),
    rabbit_ct_helpers:eventually(
      ?_assert(is_pid(rpc(Config, 0, rabbit_mqtt_retainer_sup, start_child_for_vhost, [?VHOST], ?RPC_TIMEOUT))),
      100, 50),
    ?assertNotEqual(Supervisor, rpc(Config, 0, erlang, whereis, [rabbit_mqtt_retainer_sup], ?RPC_TIMEOUT)),
    ?assertEqual(pong, emqtt:ping(C)),
    {ok, _} = emqtt:publish(C, <<"restarted">>, <<"value">>, [{retain, true}, {qos, 1}]),
    ok = emqtt:disconnect(C).

%% Restarts the retainer with a store that cannot be opened. The retainer starts the
%% store again within five seconds once the failure is removed.
with_store_start_failure(Config, Fun) ->
    Mod = rabbit_mqtt_retained_msg_store_dets,
    ok = rpc(Config, 0, meck, new, [Mod, [passthrough, no_link]], ?RPC_TIMEOUT),
    try
        ok = rpc(Config, 0, meck, expect, [Mod, recover, 2, meck:raise(error, unreadable)], ?RPC_TIMEOUT),
        ok = rpc(Config, 0, meck, expect, [Mod, new, 2, meck:raise(error, unreadable)], ?RPC_TIMEOUT),
        Retainer = rpc(Config, 0, rabbit_mqtt_retainer, whereis, [?VHOST], ?RPC_TIMEOUT),
        true = rpc(Config, 0, erlang, exit, [Retainer, kill], ?RPC_TIMEOUT),
        rabbit_ct_helpers:eventually(?_assertMatch(#{store_available := false}, retainer_info(Config)), 100, 50),
        Fun()
    after
        ok = rpc(Config, 0, meck, unload, [Mod], ?RPC_TIMEOUT),
        rabbit_ct_helpers:eventually(?_assertMatch(#{store_available := true}, retainer_info(Config)), 500, 30)
    end.

retainer_info(Config) ->
    case rpc(Config, 0, rabbit_mqtt_retainer, whereis, [?VHOST], ?RPC_TIMEOUT) of
        undefined -> undefined;
        Pid -> rpc(Config, 0, rabbit_mqtt_retainer, info, [Pid], ?RPC_TIMEOUT)
    end.

replay_metrics(Config) ->
    Topic = <<"metrics/a">>,
    seed_retained(Config, [{Topic, #mqtt_msg{retain = true, qos = 1, topic = Topic, payload = <<"value">>, props = #{}}}]),
    Before = metrics_snapshot(Config),
    C = connect(client_id(?FUNCTION_NAME), Config),
    try
        {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
        ?assertEqual([{Topic, <<"value">>}], collect(C)),
        {ok, _, [1]} = emqtt:subscribe(C, <<"metrics/#">>, qos1),
        ?assertEqual([{Topic, <<"value">>}], collect(C)),
        {ok, _, [1]} = emqtt:subscribe(C, <<"metrics/missing">>, qos1),
        ?assertEqual([], collect(C)),
        After = metrics_snapshot(Config),
        ?assertEqual(3, metric_count(replays_total, completed, After) - metric_count(replays_total, completed, Before)),
        ?assertEqual(2, metric_count(replay_messages_total, none, After) - metric_count(replay_messages_total, none, Before)),
        ?assertEqual(3, histogram_count(replay_duration_seconds, After) - histogram_count(replay_duration_seconds, Before)),
        with_replay_limit(Config, 0, fun() ->
            {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
            ?assertEqual([], collect(C))
        end),
        ?assertEqual(metric_count(replays_total, completed, After),
                     metric_count(replays_total, completed, metrics_snapshot(Config)))
    after catch emqtt:disconnect(C) end.

metrics_snapshot(Config) ->
    rpc(Config, 0, rabbit_mqtt_retained_metrics, snapshot, [], ?RPC_TIMEOUT).

metric_count(Name, Label, Rows) ->
    lists:sum([N || {{counter, _, M, L}, N} <- Rows, M =:= Name, L =:= Label]).

histogram_count(Name, Rows) ->
    lists:sum([element(2, Row) || Row <- Rows,
               tuple_size(element(1, Row)) =:= 3,
               element(1, element(1, Row)) =:= histogram,
               element(3, element(1, Row)) =:= Name]).
