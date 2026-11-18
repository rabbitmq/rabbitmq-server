-module(util).

-include("rabbit_mqtt.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(AWAIT_EVENTS_TIMEOUT, 30_000).

-export([all_connection_pids/1,
         publish_qos1_timeout/4,
         publish_retained_burst/2,
         sync_publish_result/3,
         get_global_counters/1,
         get_global_counters/2,
         get_global_counters/3,
         get_global_counters/4,
         expect_publishes/3,
         connect/2,
         connect/3,
         connect/4,
         start_client/4,
         get_events/1,
         get_events/2,
         await_events/2,
         await_events/3,
         assert_event_type/2,
         assert_event_prop/2,
         assert_message_expiry_interval/2,
         await_exit/1,
         await_exit/2,
         non_clean_sess_opts/0,
         enable_plugin/2,
         qos0_registry_enabled/1
        ]).

all_connection_pids(Config) ->
    Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Result = erpc:multicall(Nodes, rabbit_mqtt, local_connection_pids, [], 5000),
    lists:append([Pids || {ok, Pids} <- Result]).

publish_qos1_timeout(Client, Topic, Payload, Timeout) ->
    Mref = erlang:monitor(process, Client),
    ok = emqtt:publish_async(Client, Topic, #{}, Payload, [{qos, 1}], infinity,
                             {fun ?MODULE:sync_publish_result/3, [self(), Mref]}),
    receive
        {Mref, Reply} ->
            erlang:demonitor(Mref, [flush]),
            Reply;
        {'DOWN', Mref, process, Client, Reason} ->
            ct:fail("client is down: ~tp", [Reason])
    after
        Timeout ->
            erlang:demonitor(Mref, [flush]),
            puback_timeout
    end.

publish_retained_burst(Client, Entries) ->
    Mon = monitor(process, Client),
    try
        Refs = [begin
                    Ref = make_ref(),
                    ok = emqtt:publish_async(Client, Topic, Payload, [{qos, 1}, {retain, true}],
                                              {fun ?MODULE:sync_publish_result/3, [self(), Ref]}),
                    Ref
                end || {Topic, Payload} <- Entries],
        [receive
             {Ref, {ok, #{reason_code := Code}}} when Code < 16#80 -> ok;
             {Ref, Error} -> ct:fail({retained_publish_failed, Error});
             {'DOWN', Mon, process, Client, Reason} -> ct:fail({publisher_down, Reason})
         after 10000 -> ct:fail(retained_publish_not_confirmed)
         end || Ref <- Refs],
        ok
    after demonitor(Mon, [flush]) end.

sync_publish_result(Caller, Mref, Result) ->
    erlang:send(Caller, {Mref, Result}).

expect_publishes(_, _, []) ->
    ok;
expect_publishes(Client, Topic, [Payload|Rest])
  when is_pid(Client) ->
    receive
        {publish, #{client_pid := Client,
                    topic := Topic,
                    payload := Payload}} ->
            expect_publishes(Client, Topic, Rest);
        {publish, #{client_pid := Client,
                    topic := Topic,
                    payload := Other}} ->
            ct:fail("Received unexpected PUBLISH payload. Expected: ~p Got: ~p",
                    [Payload, Other])
    after 5000 ->
              {publish_not_received, Payload}
    end.

get_global_counters(Config) ->
    get_global_counters(Config, rabbit_ct_helpers:get_config(Config, mqtt_version, v4)).

get_global_counters(Config, ProtoVer) ->
    get_global_counters(Config, ProtoVer, 0).

get_global_counters(Config, ProtoVer, Node) ->
    get_global_counters(Config, ProtoVer, Node, #{}).

get_global_counters(Config, v3, Node, Labels) ->
    get_global_counters(Config, ?MQTT_PROTO_V3, Node, Labels);
get_global_counters(Config, v4, Node, Labels) ->
    get_global_counters(Config, ?MQTT_PROTO_V4, Node, Labels);
get_global_counters(Config, v5, Node, Labels) ->
    get_global_counters(Config, ?MQTT_PROTO_V5, Node, Labels);
get_global_counters(Config, Proto, Node, Labels) ->
    maps:get(Labels#{protocol => Proto},
             rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_global_counters, overview, [])).

get_events(Node) ->
    timer:sleep(500), %% events are sent and processed asynchronously
    take_events(Node).

get_events(Node, Type) ->
    filter_events(Type, get_events(Node)).

await_events(Node, N) ->
    await_events(Node, N, ?AWAIT_EVENTS_TIMEOUT, [], fun(Events) -> Events end).

await_events(Node, Type, N) ->
    await_events(Node, N, ?AWAIT_EVENTS_TIMEOUT, [],
                 fun(Events) -> filter_events(Type, Events) end).

%% `take_state/1` drains the recorder, therefore we need to accumulate
%% the values across ticks/calls
await_events(Node, N, Timeout, Acc0, Filter) ->
    case Acc0 ++ Filter(take_events(Node)) of
        Acc when length(Acc) >= N ->
            Acc;
        Acc when Timeout =< 0 ->
            ct:fail({not_enough_events, Node, N, Acc});
        Acc ->
            timer:sleep(100),
            await_events(Node, N, Timeout - 100, Acc, Filter)
    end.

take_events(Node) ->
    Result = gen_event:call({rabbit_event, Node}, event_recorder, take_state),
    ?assert(is_list(Result)),
    Result.

filter_events(Type, Events) ->
    lists:filter(fun(#event{type = T}) ->
                         T =:= Type
                 end, Events).

assert_event_type(ExpectedType, #event{type = ActualType}) ->
    ?assertEqual(ExpectedType, ActualType).

assert_event_prop(ExpectedProp = {Key, _Value}, #event{props = Props}) ->
    ?assertEqual(ExpectedProp, lists:keyfind(Key, 1, Props));
assert_event_prop(ExpectedProps, Event)
  when is_list(ExpectedProps) ->
    lists:foreach(fun(P) ->
                          assert_event_prop(P, Event)
                  end, ExpectedProps).

assert_message_expiry_interval(Expected, Actual)
  when is_integer(Expected),
       is_integer(Actual) ->
    ?assert(Expected >= Actual - 1),
    ?assert(Expected =< Actual + 1).

await_exit(Pid) ->
    receive
        {'EXIT', Pid, _} -> ok
    after
        30_000 -> ct:fail({missing_exit, Pid})
    end.

await_exit(Pid, Reason) ->
    receive
        {'EXIT', Pid, Reason} -> ok
    after
        30_000 -> ct:fail({missing_exit, Pid})
    end.

%% "CleanStart=0 and SessionExpiry=0xFFFFFFFF (UINT_MAX) for
%% MQTT 5.0 would provide the same as CleanSession=0 for 3.1.1."
%% https://issues.oasis-open.org/projects/MQTT/issues/MQTT-538
non_clean_sess_opts() ->
    [{clean_start, false},
     {properties, #{'Session-Expiry-Interval' => 16#FFFFFFFF}}].

connect(ClientId, Config) ->
    connect(ClientId, Config, []).

connect(ClientId, Config, AdditionalOpts) ->
    connect(ClientId, Config, 0, AdditionalOpts).

connect(ClientId, Config, Node, AdditionalOpts) ->
    {C, Connect} = start_client(ClientId, Config, Node, AdditionalOpts),
    {ok, _Properties} = Connect(C),
    C.

start_client(ClientId, Config, Node, AdditionalOpts) ->
    {Port, WsOpts, Connect} =
    case rabbit_ct_helpers:get_config(Config, websocket, false) of
        false ->
            {rabbit_ct_broker_helpers:get_node_config(Config, Node, tcp_port_mqtt),
             [],
             fun emqtt:connect/1};
        true ->
            {rabbit_ct_broker_helpers:get_node_config(Config, Node, tcp_port_web_mqtt),
             [{ws_path, "/ws"},
              %% Gun defaults to a 1MB limit on incoming WebSocket frames,
              %% which is smaller than messages some test cases send.
              {ws_upgrade_options, [{max_frame_size, infinity}]}],
             fun emqtt:ws_connect/1}
    end,
    ProtoVer = proplists:get_value(
                 proto_ver,
                 AdditionalOpts,
                 rabbit_ct_helpers:get_config(Config, mqtt_version, v4)),
    Options = [{host, "localhost"},
               {port, Port},
               {proto_ver, ProtoVer},
               {clientid, rabbit_data_coercion:to_binary(ClientId)}
              ] ++ WsOpts ++ AdditionalOpts,
    {ok, C} = emqtt:start_link(Options),
    {C, Connect}.

%% Suites that force feature flags on init leave `rabbitmq_5.0.0' disabled,
%% which the QoS 0 registry needs. It can't be enabled in mixed-version clusters.
enable_plugin(Config, Plugin) ->
    Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    [rabbit_ct_broker_helpers:enable_plugin(Config, Node, Plugin)
     || Node <- Nodes],
    case Plugin of
        rabbitmq_mqtt ->
            _ = rabbit_ct_broker_helpers:enable_feature_flag(Config, ?QOS0_REGISTRY_FEATURE_FLAG),
            ok;
        _ ->
            ok
    end.

qos0_registry_enabled(Config) ->
    rabbit_ct_broker_helpers:is_feature_flag_enabled(Config, ?QOS0_REGISTRY_FEATURE_FLAG) andalso
    rabbit_ct_broker_helpers:rpc(Config, 0, application, get_env,
                                 [?APP_NAME, qos0_registry, true]) =/= false.
