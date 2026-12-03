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

-import(rabbit_ct_helpers, [eventually/1]).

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
       ,wss_http2_send_buffer_soft_limit
       ,wss_http2_send_buffer_hard_limit
       ,wss_http2_backlog
       ,wss_http2_closed_before_login
       ,wss_http2_paused_input
       ,stream_handler_send_buffer_full
       ,ping_rate_limit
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
    {close, {1003, _}} = rfc6455_client:recv(WS, timer:seconds(1)).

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
                 (packet_fragment_SUITE:subscribe_packet(1, 4))/binary,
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

session_state(Reader) ->
    QName = rabbit_misc:r(<<"/">>, queue, rabbit_mqtt_util:queue_name_bin(<<"TestConsumer">>, 0)),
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

wss_http2_send_buffer_soft_limit(Config) ->
    wss_http2_send_buffer_limit(Config, max_stream_buffer_size, 2000).

wss_http2_send_buffer_hard_limit(Config) ->
    wss_http2_send_buffer_limit(Config, max_connection_buffer_size, 60_000).

wss_http2_send_buffer_limit(Config, Limit, Grace) ->
    {ok, _} = application:ensure_all_started(gun),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_web_mqtt_tls),
    Refs = [Ref || {acceptor, _, P} = Ref <- maps:keys(rabbit_ct_broker_helpers:rpc(Config, 0, ranch, info, [])),
                   P =:= Port],
    Opts = [{Ref, rabbit_ct_broker_helpers:rpc(Config, 0, ranch, get_protocol_options, [Ref])} || Ref <- Refs],
    MaxMessageSize = rabbit_ct_broker_helpers:rpc(Config, 0, persistent_term, get, [max_message_size]),
    MaxConnectionBufferSize = MaxMessageSize + 8 * 1024 * 1024,
    [#{max_stream_buffer_size := 8_000_000, max_connection_buffer_size := MaxConnectionBufferSize} = O
     || {_, O} <- Opts],
    [ok = rabbit_ct_broker_helpers:rpc(Config, 0, ranch, set_protocol_options,
                                       [Ref, O#{Limit => 1000}])
     || {Ref, O} <- Opts],
    {ok, 30_000 = Timeout} = rabbit_ct_broker_helpers:rpc(Config, 0, application, get_env, [rabbitmq_web_mqtt, stream_buffer_full_timeout]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_web_mqtt, stream_buffer_full_timeout, Grace]),
    try
        {ok, ConnPid} = gun:open("localhost", Port, #{
            transport => tls,
            tls_opts => [{verify, verify_none}],
            protocols => [http2],
            http2_opts => #{notify_settings_changed => true,
                            initial_stream_window_size => 0},
            ws_opts => #{protocols => [{<<"mqtt">>, gun_ws_h}]}
        }),
        {ok, http2} = gun:await_up(ConnPid),
        {notify, settings_changed, #{enable_connect_protocol := true}}
            = gun:await(ConnPid, undefined),
        StreamRef = gun:ws_upgrade(ConnPid, "/ws", []),
        {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, StreamRef),
        Publish = {binary, <<16#30, 103, 0, 1, $t, 0:800>>},
        gun:ws_send(ConnPid, StreamRef, [{binary, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()},
                                         {binary, <<16#82, 6, 0, 1, 0, 1, $t, 0>>}]),
        T0 = erlang:monotonic_time(millisecond),
        {error, {stream_error, {stream_error, internal_error, _}}} = publish_until_reset(ConnPid, StreamRef, Publish, 30),
        case Limit of
            max_stream_buffer_size -> ?assert(erlang:monotonic_time(millisecond) - T0 >= Grace);
            max_connection_buffer_size -> ok
        end,
        StreamRef2 = gun:ws_upgrade(ConnPid, "/ws", []),
        {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, StreamRef2),
        ConnProcs = lists:append([rabbit_ct_broker_helpers:rpc(Config, 0, ranch, procs, [Ref, connections])
                                  || Ref <- Refs]),
        ?assertNotEqual([], ConnProcs),
        [begin
             true = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, garbage_collect, [Proc]),
             {memory, Mem} = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, process_info, [Proc, memory]),
             ?assert(Mem < 200_000)
         end || Proc <- ConnProcs],
        ok = gun:close(ConnPid)
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_web_mqtt, stream_buffer_full_timeout, Timeout]),
        [ok = rabbit_ct_broker_helpers:rpc(Config, 0, ranch, set_protocol_options, [Ref, O]) || {Ref, O} <- Opts]
    end.

wss_http2_backlog(Config) ->
    ClientId = <<"backlog">>,
    MqttOpts = [{host, "localhost"},
                {port, rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_mqtt)},
                {proto_ver, v4}],
    {ok, Sub} = emqtt:start_link([{clientid, ClientId}, {clean_start, false} | MqttOpts]),
    {ok, _} = emqtt:connect(Sub),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"t">>, qos0),
    ok = emqtt:disconnect(Sub),
    {ok, Pub} = emqtt:start_link(MqttOpts),
    {ok, _} = emqtt:connect(Pub),
    Payload = binary:copy(<<"x">>, 50_000),
    try
        [{ok, _} = emqtt:publish(Pub, <<"t">>, Payload, qos1) || _ <- lists:seq(1, 800)],
        ok = emqtt:disconnect(Pub),
        {ConnPid, StreamRef} = open_wss_http2(Config),
        gun:ws_send(ConnPid, StreamRef, {binary, <<16#10, 19, 0, 4, "MQTT", 4, 0, 0, 60, 0, 7, ClientId/binary>>}),
        {ws, {binary, <<16#20, 2, 1, 0>>}} = gun:await(ConnPid, StreamRef),
        [{ws, {binary, <<16#30, _/binary>>}} = gun:await(ConnPid, StreamRef, 10_000) || _ <- lists:seq(1, 800)],
        ok = gun:close(ConnPid)
    after
        {ok, Clean} = emqtt:start_link([{clientid, ClientId}, {clean_start, true} | MqttOpts]),
        {ok, _} = emqtt:connect(Clean),
        ok = emqtt:disconnect(Clean)
    end.

wss_http2_paused_input(Config) ->
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_web_mqtt_tls),
    Refs = [Ref || {acceptor, _, P} = Ref <- maps:keys(rabbit_ct_broker_helpers:rpc(Config, 0, ranch, info, [])),
                   P =:= Port],
    Opts = [{Ref, rabbit_ct_broker_helpers:rpc(Config, 0, ranch, get_protocol_options, [Ref])} || Ref <- Refs],
    [ok = rabbit_ct_broker_helpers:rpc(Config, 0, ranch, set_protocol_options,
                                       [Ref, O#{max_stream_buffer_size => 1000}])
     || {Ref, O} <- Opts],
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_web_mqtt, stream_buffer_full_timeout, 60_000]),
    try
        {ConnPid, StreamRef} = open_wss_http2(Config, #{initial_stream_window_size => 0}),
        gun:ws_send(ConnPid, StreamRef, [{binary, rabbit_ws_test_util:mqtt_3_1_1_connect_packet()},
                                         {binary, <<16#82, 6, 0, 1, 0, 1, $t, 1>>}]),
        eventually(?_assertEqual(1, num_mqtt_connections(Config, 0))),
        [Relay] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_mqtt, local_connection_pids, []),
        Large = {binary, <<16#30, 16#f3, 16#93, 16#09, 0, 1, $t, 0:1_200_000>>},
        Waiting = {current_function, {rabbit_web_mqtt_stream_handler, await_sync, 3}},
        Wait = fun() ->
                       gun:ws_send(ConnPid, StreamRef, Large),
                       Waiting =:= rabbit_ct_broker_helpers:rpc(Config, 0, erlang, process_info,
                                                                [Relay, current_function])
               end,
        rabbit_ct_helpers:await_condition(Wait, 30_000),
        Publish = {binary, <<16#30, 103, 0, 1, $t, 0:800>>},
        gun:ws_send(ConnPid, StreamRef, lists:duplicate(100_000, Publish)),
        timer:sleep(2000),
        Waiting = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, process_info, [Relay, current_function]),
        {messages, Msgs} = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, process_info, [Relay, messages]),
        Queued = lists:sum([iolist_size(Data) || {'$cowboy_relay_data', _, _, Data} <- Msgs]),
        ct:pal("~b bytes of incoming data are queued", [Queued]),
        ?assert(Queued < 4_000_000),
        ok = gun:close(ConnPid)
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_web_mqtt, stream_buffer_full_timeout, 30_000]),
        [ok = rabbit_ct_broker_helpers:rpc(Config, 0, ranch, set_protocol_options, [Ref, O]) || {Ref, O} <- Opts]
    end.

stream_handler_send_buffer_full(_Config) ->
    M = rabbit_web_mqtt_stream_handler,
    ok = application:set_env(rabbitmq_web_mqtt, stream_buffer_full_timeout, 500),
    try
        {[], S0} = M:init(1, #{}, #{stream_handlers => []}),
        {[], S1} = M:info(1, {switch_protocol, #{}, undefined,
                              #{data_delivery => relay, data_delivery_pid => self()}}, S0),
        Stream = {self(), 1},
        receive {stream_buffer_sync, {Stream, 0}} -> ok after 1000 -> ct:fail(no_sync_state) end,
        {ok, {Stream, 10}} = M:sync(<<0:80>>, {Stream, 0}, true),
        {[], _} = M:info(1, stream_buffer_sync, S1),
        receive stream_buffer_synced -> ok after 1000 -> ct:fail(not_synced) end,
        {[], S2} = M:info(1, {alarm, stream_buffer_full, on}, S1),
        {[], S2a} = M:info(1, stream_buffer_sync, S2),
        receive stream_buffer_full -> ok after 1000 -> ct:fail(not_full) end,
        receive stream_buffer_synced -> ct:fail(synced_while_full) after 100 -> ok end,
        {[], S3} = M:info(1, {alarm, stream_buffer_full, off}, S2a),
        receive stream_buffer_synced -> ok after 1000 -> ct:fail(not_resumed) end,
        receive send_buffer_limit_reached -> ct:fail(timer_not_cancelled)
        after 700 -> ok
        end,
        {[], S4} = M:info(1, {alarm, stream_buffer_full, on}, S3),
        self() ! stream_buffer_full,
        send_buffer_limit_reached = M:sync(<<0:8_000_000>>, {Stream, 0}, true),
        receive {Stream, stream_buffer_sync} -> ok after 1000 -> ct:fail(no_sync) end,
        receive {'$cowboy_relay_command', Stream, passive} -> ok after 1000 -> ct:fail(not_passive) end,
        receive {'$cowboy_relay_command', Stream, active} -> ok after 1000 -> ct:fail(not_active) end,
        {[{internal_error, buffer_full, _}], _} = M:info(1, {'EXIT', self(), normal}, S4),
        {[], _} = M:info(1, {alarm, connection_buffer_full, on}, S1),
        receive send_buffer_limit_reached -> ok after 1000 -> ct:fail(not_stopped) end,
        {[], S5} = M:info(1, {'EXIT', self(), normal}, S1),
        {[{internal_error, buffer_full, _}], _} = M:info(1, {alarm, connection_buffer_full, on}, S5)
    after
        ok = application:unset_env(rabbitmq_web_mqtt, stream_buffer_full_timeout)
    end.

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

publish_until_reset(ConnPid, StreamRef, Publish, N) when N > 0 ->
    gun:ws_send(ConnPid, StreamRef, lists:duplicate(20, Publish)),
    case gun:await(ConnPid, StreamRef, 1000) of
        {error, timeout} -> publish_until_reset(ConnPid, StreamRef, Publish, N - 1);
        Other -> Other
    end.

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
