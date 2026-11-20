%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(web_mqtt_system_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbitmq_mqtt/include/rabbit_mqtt_packet.hrl").

-compile([export_all, nowarn_export_all]).

-import(rabbit_ct_helpers, [eventually/1, eventually/3]).
-import(rabbit_ct_broker_helpers, [rpc/4]).

all() ->
    [{group, tests}].

groups() ->
    [
     {tests, [],
      [no_websocket_subprotocol
       ,unsupported_websocket_subprotocol
       ,unacceptable_data_type
       ,handle_invalid_packets
       ,pipelined_packet_cleanup
       ,duplicate_connect
       ,wss_http2
       ,wss_http2_closed_before_login
       ,ping_rate_limit
       ,stats_timer_stops_when_idle
       ,stats_timer_restarts_on_ping
       ,stats_timer_restarts_on_reply
      ]}
    ].

suite() ->
    [{timetrap, {minutes, 2}}].

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, ?MODULE},
        {protocol, "ws"}
      ]),
    Config2 = rabbit_ct_helpers:run_setup_steps(Config1),
    {rmq_certsdir, CertsDir} = proplists:lookup(rmq_certsdir, Config2),
    Config3 = rabbit_ct_helpers:merge_app_env(
                Config2,
                {rabbitmq_web_mqtt,
                 [{ssl_config,
                   [{cacertfile, filename:join([CertsDir, "testca", "cacert.pem"])},
                    {certfile, filename:join([CertsDir, "server", "cert.pem"])},
                    {keyfile, filename:join([CertsDir, "server", "key.pem"])},
                    %% We only want to ensure HTTP/2 Websocket is working.
                    {fail_if_no_peer_cert, false},
                    {versions, ['tlsv1.3']},
                    %% We hard code this port number here because it will be computed later by
                    %% rabbit_ct_broker_helpers:init_tcp_port_numbers/3 when we start the broker.
                    %% (The alternative is to first start the broker, stop the rabbitmq_web_amqp app,
                    %% configure tls_config, and then start the app again.)
                    {port, 21010}
                   ]}]}),
    rabbit_ct_helpers:run_setup_steps(Config3,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testsuite cases
%% -------------------------------------------------------------------

no_websocket_subprotocol(Config) ->
    websocket_subprotocol(Config, []).

unsupported_websocket_subprotocol(Config) ->
    websocket_subprotocol(Config, ["not-mqtt-protocol"]).

%% "The client MUST include “mqtt” in the list of WebSocket Sub Protocols it offers" [MQTT-6.0.0-3].
websocket_subprotocol(Config, SubProtocol) ->
    PortStr = rabbit_ws_test_util:get_web_mqtt_port_str(Config),
    WS = rfc6455_client:new("ws://localhost:" ++ PortStr ++ "/ws", self(), undefined, SubProtocol),
    {_, [{http_response, Res}]} = rfc6455_client:open(WS),
    {'HTTP/1.1', 400, <<"Bad Request">>, _} = cow_http:parse_status_line(rabbit_data_coercion:to_binary(Res)),
    rfc6455_client:send_binary(WS, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()),
    {close, _} = rfc6455_client:recv(WS, timer:seconds(1)).

%% "MQTT Control Packets MUST be sent in WebSocket binary data frames. If any other type
%% of data frame is received the recipient MUST close the Network Connection" [MQTT-6.0.0-1].
unacceptable_data_type(Config) ->
    PortStr = rabbit_ws_test_util:get_web_mqtt_port_str(Config),
    WS = rfc6455_client:new("ws://localhost:" ++ PortStr ++ "/ws", self(), undefined, ["mqtt"]),
    {ok, _} = rfc6455_client:open(WS),
    rfc6455_client:send(WS, "not-binary-data"),
    {close, {1003, _}} = rfc6455_client:recv(WS, timer:seconds(1)),

    %% The refusal is logged, but without the payload of the frame.
    eventually(?_assertMatch({_, _}, binary:match(node_log(Config),
                                                  <<"unexpected WebSocket frame">>)),
               500, 20),
    ?assertEqual(nomatch, binary:match(node_log(Config), <<"not-binary-data">>)).

handle_invalid_packets(Config) ->
    PortStr = rabbit_ws_test_util:get_web_mqtt_port_str(Config),
    WS = rfc6455_client:new("ws://localhost:" ++ PortStr ++ "/ws", self(), undefined, ["mqtt"]),
    {ok, _} = rfc6455_client:open(WS),
    Bin = <<"GET / HTTP/1.1\r\nHost: www.rabbitmq.com\r\nUser-Agent: curl/7.43.0\r\nAccept: */*">>,
    rfc6455_client:send_binary(WS, Bin),
    {close, {1002, _}} = rfc6455_client:recv(WS, timer:seconds(1)).

%% "A Client can only send the CONNECT Packet once over a Network Connection.
%% The Server MUST process a second CONNECT Packet sent from a Client as a protocol
%% violation and disconnect the Client [MQTT-3.1.0-2].
duplicate_connect(Config) ->
    Url = "ws://127.0.0.1:" ++ rabbit_ws_test_util:get_web_mqtt_port_str(Config) ++ "/ws",
    WS = rfc6455_client:new(Url, self(), undefined, ["mqtt"]),
    {ok, _} = rfc6455_client:open(WS),

    %% 1st CONNECT should succeed.
    rfc6455_client:send_binary(WS, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()),
    {binary, _P} = rfc6455_client:recv(WS),
    eventually(?_assertEqual(1, num_mqtt_connections(Config, 0))),

    %% 2nd CONNECT should fail.
    process_flag(trap_exit, true),
    rfc6455_client:send_binary(WS, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()),
    eventually(?_assertEqual(0, num_mqtt_connections(Config, 0))),
    receive {'EXIT', WS, _} -> ok
    after 500 -> ct:fail("expected web socket to exit")
    end.

pipelined_packet_cleanup(Config) ->
    Test = self(),
    rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    ok = rabbit_ct_broker_helpers:rpc(Config, meck, new, [rabbit_mqtt_processor, [no_link, passthrough]]),
    FailPing = fun(#mqtt_packet{fixed = #mqtt_packet_fixed{type = ?PINGREQ}}, _) ->
                       Test ! {pingreq, self(), ?MODULE:session_state(self())},
                       error(test_packet_failure);
                  (Packet, State) ->
                       meck:passthrough([Packet, State])
               end,
    try
        ok = rabbit_ct_broker_helpers:rpc(Config, meck, expect,
                                          [rabbit_mqtt_processor, process_packet, FailPing]),
        Data = <<(rabbit_ws_test_util:mqtt_3_1_1_connect_packet())/binary,
                 (subscribe_qos1_packet())/binary,
                 (packet_fragment_SUITE:pingreq_packet())/binary>>,
        lists:foreach(fun(Transport) -> assert_pipelined_packet_cleanup(Transport, Data, Config) end,
                      [tcp, websocket])
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, meck, unload, [rabbit_mqtt_processor])
    end.

assert_pipelined_packet_cleanup(Transport, Data, Config) ->
    send_mqtt_packets(Transport, Data, Config),
    Reader = receive {pingreq, Pid, State} ->
                     ?assertEqual({true, true, true}, State),
                     Pid
             after 5000 -> ct:fail({missing_pingreq, Transport})
             end,
    eventually(?_assertEqual({false, false, false},
                             rabbit_ct_broker_helpers:rpc(Config, ?MODULE, session_state, [Reader]))).

subscribe_qos1_packet() ->
    Body = <<1:16, 1:16, "a", 1>>,
    <<?SUBSCRIBE:4, 2:4, (byte_size(Body)), Body/binary>>.

session_state(Reader) ->
    QName = rabbit_misc:r(<<"/">>, queue, rabbit_mqtt_util:queue_name_bin(<<"TestConsumer">>, 1)),
    Exchange = rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>),
    Tracked = rabbit_connection_tracking:list_of_user(<<"guest">>),
    {rabbit_amqqueue:exists(QName),
     rabbit_binding:list_for_source_and_destination(Exchange, QName) =/= [],
     lists:keymember(Reader, #tracked_connection.pid, Tracked)}.

send_mqtt_packets(tcp, Data, Config) ->
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_mqtt),
    {ok, Socket} = gen_tcp:connect(localhost, Port, [binary, {active, false}]),
    ok = gen_tcp:send(Socket, Data);
send_mqtt_packets(websocket, Data, Config) ->
    Url = "ws://localhost:" ++ rabbit_ws_test_util:get_web_mqtt_port_str(Config) ++ "/ws",
    WS = rfc6455_client:new(Url, self(), undefined, ["mqtt"]),
    unlink(WS),
    {ok, _} = rfc6455_client:open(WS),
    rfc6455_client:send_binary(WS, Data).

wss_http2(Config) ->
    {ok, _} = application:ensure_all_started(gun),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_web_mqtt_tls),
    {ok, ConnPid} = gun:open("localhost", Port, #{
        transport => tls,
        tls_opts => [{verify, verify_none}],
        protocols => [http2],
        http2_opts => #{notify_settings_changed => true},
        ws_opts => #{protocols => [{<<"mqtt">>, gun_ws_h}]}
    }),
    {ok, http2} = gun:await_up(ConnPid),
    {notify, settings_changed, #{enable_connect_protocol := true}}
        = gun:await(ConnPid, undefined),
    StreamRef = gun:ws_upgrade(ConnPid, "/ws", []),
    {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, StreamRef),
    gun:ws_send(ConnPid, StreamRef, {binary, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()}),
    {ws, {binary, _P}} = gun:await(ConnPid, StreamRef),
    eventually(?_assertEqual(1, num_mqtt_connections(Config, 0))),
    ok.

wss_http2_closed_before_login(Config) ->
    {ConnPid, StreamRef} = open_wss_http2(Config, #{initial_stream_window_size => 0}),
    gun:ws_send(ConnPid, StreamRef, lists:duplicate(5, {ping, <<0:1000>>}) ++ [close]),
    {error, {stream_error, {stream_error, internal_error, _}}} = gun:await(ConnPid, StreamRef, 5000),
    ok = gun:close(ConnPid).

ping_rate_limit(Config) ->
    Connect = {binary, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()},
    {ConnPid1, StreamRef1} = open_wss_http2(Config),
    gun:ws_send(ConnPid1, StreamRef1, lists:duplicate(10, ping) ++ [Connect]),
    {ws, {binary, _}} = gun:await(ConnPid1, StreamRef1),
    ok = gun:close(ConnPid1),

    {ConnPid2, StreamRef2} = open_wss_http2(Config),
    gun:ws_send(ConnPid2, StreamRef2, Connect),
    {ws, {binary, _}} = gun:await(ConnPid2, StreamRef2),
    gun:ws_send(ConnPid2, StreamRef2, lists:duplicate(30, ping)),
    {ws, {close, 1002, _}} = gun:await(ConnPid2, StreamRef2),
    ok = gun:close(ConnPid2).

stats_timer_stops_when_idle(Config0) ->
    Config = rabbit_ct_helpers:set_config(Config0, {websocket, true}),
    {ok, Interval} = rpc(Config, application, get_env, [rabbit, collect_statistics_interval]),
    %% Shorter than the 3 second window below.
    ok = rpc(Config, application, set_env, [rabbit, collect_statistics_interval, 2000]),
    C = rabbit_web_mqtt_test_util:connect(?FUNCTION_NAME, Config, []),
    ok = rpc(Config, application, set_env, [rabbit, collect_statistics_interval, Interval]),
    rabbit_ct_helpers:await_condition(fun() ->
        length(rpc(Config, rabbit_mqtt, local_connection_pids, [])) =:= 1
    end, 30_000),
    [Pid] = rpc(Config, rabbit_mqtt, local_connection_pids, []),
    rabbit_ct_helpers:await_condition(fun() ->
        rpc(Config, ets, lookup, [connection_coarse_metrics, Pid]) =/= []
    end, 30_000),
    Reductions = fun() -> rpc(Config, erlang, process_info, [Pid, reductions]) end,
    Idle = fun(_) ->
                   R = Reductions(),
                   timer:sleep(3000),
                   R =:= Reductions()
           end,
    ?assert(lists:any(Idle, lists:seq(1, 10))),
    ok = emqtt:disconnect(C).

stats_timer_restarts_on_ping(Config) ->
    {ok, Interval} = rpc(Config, application, get_env, [rabbit, collect_statistics_interval]),
    ok = rpc(Config, application, set_env, [rabbit, collect_statistics_interval, 1000]),
    {ConnPid, StreamRef} = open_wss_http2(Config),
    ok = rpc(Config, application, set_env, [rabbit, collect_statistics_interval, Interval]),
    gun:ws_send(ConnPid, StreamRef, {binary, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()}),
    {ws, {binary, _}} = gun:await(ConnPid, StreamRef),
    eventually(?_assertEqual(1, num_mqtt_connections(Config, 0))),
    [Pid] = rpc(Config, rabbit_mqtt, local_connection_pids, []),
    RecvOct = fun() ->
                      case rpc(Config, ets, lookup, [connection_coarse_metrics, Pid]) of
                          [{_, N, _, _, _}] -> N;
                          [] -> 0
                      end
              end,
    rabbit_ct_helpers:await_condition(fun() -> RecvOct() > 0 end, 30_000),
    RecvOct0 = RecvOct(),
    gun:ws_send(ConnPid, StreamRef, ping),
    rabbit_ct_helpers:await_condition(fun() -> RecvOct() > RecvOct0 end, 30_000),
    ok = gun:close(ConnPid).

stats_timer_restarts_on_reply(Config0) ->
    Config = rabbit_ct_helpers:set_config(Config0, {websocket, true}),
    {ok, Interval} = rpc(Config, application, get_env, [rabbit, collect_statistics_interval]),
    ok = rpc(Config, application, set_env, [rabbit, collect_statistics_interval, 2000]),
    Sub = rabbit_web_mqtt_test_util:connect(<<"sub">>, Config, []),
    ok = rpc(Config, application, set_env, [rabbit, collect_statistics_interval, Interval]),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"t">>),
    eventually(?_assertEqual(1, num_mqtt_connections(Config, 0))),
    [Pid] = rpc(Config, rabbit_mqtt, local_connection_pids, []),
    Pub = rabbit_web_mqtt_test_util:connect(<<"pub">>, Config, []),
    ok = rpc(Config, sys, suspend, [Pid]),
    ok = emqtt:publish(Pub, <<"t">>, <<"m">>),
    rabbit_ct_helpers:await_condition(fun() ->
        {messages, Msgs} = rpc(Config, erlang, process_info, [Pid, messages]),
        lists:member(emit_stats, Msgs)
    end, 30_000),
    %% Handling the delivery queues its reply behind `emit_stats`.
    ?assertMatch({messages, [{'$gen_cast', {queue_event, _, _}}, emit_stats]},
                 rpc(Config, erlang, process_info, [Pid, messages])),
    ok = rpc(Config, sys, resume, [Pid]),
    receive {publish, #{payload := <<"m">>}} -> ok
    after 30_000 -> ct:fail(missing_publish)
    end,
    [{send_oct, SendOct}] = rpc(Config, rabbit_web_mqtt_handler, info, [Pid, [send_oct]]),
    rabbit_ct_helpers:eventually(
      ?_assertMatch([{_, _, SendOct, _, _}],
                    rpc(Config, ets, lookup, [connection_coarse_metrics, Pid])),
      500, 20),
    ok = emqtt:disconnect(Sub),
    ok = emqtt:disconnect(Pub).

%% -------------------------------------------------------------------
%% Internal helpers
%% -------------------------------------------------------------------

%% Web mqtt connections are tracked together with mqtt connections
num_mqtt_connections(Config, Node) ->
    length(rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_mqtt, local_connection_pids, [])).

open_wss_http2(Config) ->
    open_wss_http2(Config, #{}).

open_wss_http2(Config, Http2Opts) ->
    {ok, _} = application:ensure_all_started(gun),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_web_mqtt_tls),
    {ok, ConnPid} = gun:open("localhost", Port, #{
        transport => tls,
        tls_opts => [{verify, verify_none}],
        protocols => [http2],
        http2_opts => Http2Opts#{notify_settings_changed => true},
        ws_opts => #{protocols => [{<<"mqtt">>, gun_ws_h}]}
    }),
    {ok, http2} = gun:await_up(ConnPid),
    {notify, settings_changed, #{enable_connect_protocol := true}}
        = gun:await(ConnPid, undefined),
    StreamRef = gun:ws_upgrade(ConnPid, "/ws", []),
    {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, StreamRef),
    {ConnPid, StreamRef}.

node_log(Config) ->
    [LogFile | _] = rabbit_ct_broker_helpers:get_node_config(Config, 0, log_locations),
    {ok, Log} = file:read_file(LogFile),
    Log.
