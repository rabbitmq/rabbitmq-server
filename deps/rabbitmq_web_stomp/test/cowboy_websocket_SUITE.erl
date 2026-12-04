%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(cowboy_websocket_SUITE).

-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbitmq_stomp/include/rabbit_stomp_frame.hrl").

all() ->
    [{group, integration},
     {group, default_login_enabled},
     {group, default_login_disabled}].

groups() ->
    [
     {integration, [],
        [
            connection_fails,
            tracked_before_connected,
            pubsub,
            pubsub_binary,
            sub_non_existent,
            disconnect,
            http_auth,
            wss_http2,
            wss_http2_send_buffer_soft_limit,
            wss_http2_send_buffer_hard_limit,
            wss_http2_backlog,
            wss_http2_closed_before_login,
            ping_rate_limit,
            frames_before_login
      ]},
      %% rabbitmq/rabbitmq-web-stomp#110
      {default_login_enabled, [],
          [
              connection_with_explicitly_provided_correct_credentials,
              connection_with_default_login_succeeds
          ]},
      %% rabbitmq/rabbitmq-web-stomp#110
      {default_login_disabled, [],
          [
              connection_with_explicitly_provided_correct_credentials,
              connection_without_credentials_fails
          ]}
    ].

init_per_suite(Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config,
                                           [{rmq_nodename_suffix, ?MODULE},
                                            {protocol, "ws"}]),
    rabbit_ct_helpers:log_environment(),
    Config2 = rabbit_ct_helpers:run_setup_steps(Config1),
    {rmq_certsdir, CertsDir} = proplists:lookup(rmq_certsdir, Config2),
    Config3 = rabbit_ct_helpers:merge_app_env(
                Config2,
                {rabbitmq_web_stomp,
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
                    {port, 21014}
                   ]}]}),
    rabbit_ct_helpers:run_setup_steps(Config3,
      rabbit_ct_broker_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(pubsub_binary, Config) ->
    rabbit_ws_test_util:update_app_env(Config, ws_frame, binary),
    Config;
init_per_testcase(http_auth, Config) ->
    rabbit_ws_test_util:update_app_env(Config, use_http_auth, true),
    Config;
init_per_testcase(_, Config) -> Config.

end_per_testcase(pubsub_binary, Config) ->
    rabbit_ws_test_util:update_app_env(Config, ws_frame, text),
    Config;
end_per_testcase(http_auth, Config) ->
    rabbit_ws_test_util:update_app_env(Config, use_http_auth, false),
    Config;
end_per_testcase(_, Config) -> Config.


connection_fails(Config) ->
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", [{"login", "uncorrect_$55"}, {"passcode", "uncorrect_$88"}]),
    {<<"ERROR">>, _, <<"Access refused for user 'uncorrect_$55'">>} = raw_recv(WS),
    {close, _} = rfc6455_client:close(WS),
    ok.

tracked_before_connected(Config) ->
    Test = self(),
    rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    Mod = rabbit_stomp_frame,
    ok = rabbit_ct_broker_helpers:rpc(Config, meck, new, [Mod, [passthrough, no_link]]),
    Serialize = fun(Frame = #stomp_frame{command = "CONNECTED"}, LF) ->
                        Tracked = rabbit_connection_tracking:list_of_user(<<"guest">>),
                        Test ! {connected, lists:keymember(self(), #tracked_connection.pid, Tracked)},
                        meck:passthrough([Frame, LF]);
                   (Frame, LF) ->
                        meck:passthrough([Frame, LF])
                end,
    try
        ok = rabbit_ct_broker_helpers:rpc(Config, meck, expect, [Mod, serialize, Serialize]),
        stomp_tcp_connect(Config),
        assert_tracked_at_reply(),
        connection_with_explicitly_provided_correct_credentials(Config),
        assert_tracked_at_reply()
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, meck, unload, [Mod])
    end.

stomp_tcp_connect(Config) ->
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, Sock} = gen_tcp:connect(localhost, Port, [binary, {active, false}]),
    ok = gen_tcp:send(Sock, stomp:marshal("CONNECT", [{"login", "guest"}, {"passcode", "guest"}])),
    {ok, _} = gen_tcp:recv(Sock, 0, 5000),
    ok = gen_tcp:close(Sock).

assert_tracked_at_reply() ->
    receive {connected, Tracked} -> ?assert(Tracked)
    after 5000 -> ct:fail(missing_connected)
    end.

connection_with_explicitly_provided_correct_credentials(Config) ->
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", [{"login", "guest"}, {"passcode", "guest"}]),

    {<<"CONNECTED">>, _, <<>>} = raw_recv(WS),
    {close, _} = rfc6455_client:close(WS),
    ok.

connection_with_default_login_succeeds(Config) ->
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", []),

    {<<"CONNECTED">>, _, <<>>} = raw_recv(WS),
    {close, _} = rfc6455_client:close(WS),
    ok.
connection_without_credentials_fails(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
                                      application, set_env,
                                      [rabbitmq_stomp, default_user, undefined]),

    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),

    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT"),

    {close, _} = raw_recv(WS),
    ok.

raw_send(WS, Command) ->
    raw_send(WS, Command, [], <<>>).

raw_send(WS, Command, Headers) ->
    raw_send(WS, Command, Headers, <<>>).
raw_send(WS, Command, Headers, Body) ->
    Frame = stomp:marshal(Command, Headers, Body),
    rfc6455_client:send(WS, Frame).

raw_recv(WS) ->
    case rfc6455_client:recv(WS) of
      {ok, P} -> stomp:unmarshal(P);
      Other   -> Other
    end.

pubsub(Config) ->
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", [{"login", "guest"}, {"passcode", "guest"}]),

    {<<"CONNECTED">>, _, <<>>} = raw_recv(WS),

    Dst = "/topic/test-" ++ stomp:list_to_hex(binary_to_list(crypto:strong_rand_bytes(8))),

    ok = raw_send(WS, "SUBSCRIBE", [{"destination", Dst},
                                    {"id", "s0"},
                                    {"durable", "true"}]),

    CustHdr1K = "x-custom-hdr-1",
    CustHdr1 = {CustHdr1K, "value1"},
    CustHdr2K = "x-custom-hdr-2",
    CustHdr2 = {CustHdr2K, "value2"},
    CustHdr3K = "custom-hdr-3",
    CustHdr3 = {CustHdr3K, "value3"},
    ok = raw_send(WS, "SEND", [{"destination", Dst}, {"content-length", "3"},
                               CustHdr1, CustHdr2, CustHdr3], <<"a\x00a">>),

    {<<"MESSAGE">>, H, <<"a\x00a">>} = raw_recv(WS),

    Dst = binary_to_list(proplists:get_value(<<"destination">>, H)),
    CustHdr1 = {CustHdr1K, binary_to_list(proplists:get_value(list_to_binary(CustHdr1K), H))},
    CustHdr2 = {CustHdr2K, binary_to_list(proplists:get_value(list_to_binary(CustHdr2K), H))},
    CustHdr3 = {CustHdr3K, binary_to_list(proplists:get_value(list_to_binary(CustHdr3K), H))},

    {close, _} = rfc6455_client:close(WS),
    ok.

%% Issue #6737
sub_non_existent(Config) ->
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", [{"login", "guest"}, {"passcode", "guest"}]),

    {<<"CONNECTED">>, _, <<>>} = raw_recv(WS),

    ok = raw_send(WS, "SUBSCRIBE", [{"destination", "/exchange/doesnotexist"},
                                    {"id", "s0"}]),

    {<<"ERROR">>, Headers, <<"no exchange 'doesnotexist' in vhost '/'">>} = raw_recv(WS),
    <<"not_found">> = proplists:get_value(<<"message">>, Headers),

    {close, _} = raw_recv(WS),
    ok.


raw_send_binary(WS, Command, Headers) ->
    raw_send_binary(WS, Command, Headers, <<>>).
raw_send_binary(WS, Command, Headers, Body) ->
    Frame = stomp:marshal(Command, Headers, Body),
    rfc6455_client:send_binary(WS, Frame).

raw_recv_binary(WS) ->
    {binary, P} = rfc6455_client:recv(WS),
    stomp:unmarshal(P).


pubsub_binary(Config) ->
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", [{"login","guest"}, {"passcode", "guest"}]),

    {<<"CONNECTED">>, _, <<>>} = raw_recv_binary(WS),

    Dst = "/topic/test-" ++ stomp:list_to_hex(binary_to_list(crypto:strong_rand_bytes(8))),

    ok = raw_send(WS, "SUBSCRIBE", [{"destination", Dst},
                                    {"id", "s0"},
                                    {"durable", "true"}]),

    ok = raw_send(WS, "SEND", [{"destination", Dst},
                              {"content-length", "3"}], <<"a\x00a">>),

    {<<"MESSAGE">>, H, <<"a\x00a">>} = raw_recv_binary(WS),
    Dst = binary_to_list(proplists:get_value(<<"destination">>, H)),

    {close, _} = rfc6455_client:close(WS).

disconnect(Config) ->
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", [{"login","guest"}, {"passcode", "guest"}]),

    {<<"CONNECTED">>, _, <<>>} = raw_recv(WS),

    ok = raw_send(WS, "DISCONNECT", []),
    {close, {1000, _}} = rfc6455_client:recv(WS),

    ok.

http_auth(Config) ->
    %% Intentionally put bad credentials in the CONNECT frame,
    %% and good credentials in the Authorization header, to
    %% confirm that the right credentials are picked.
    PortStr = rabbit_ws_test_util:get_web_stomp_port_str(Config),
    Protocol = ?config(protocol, Config),
    WS = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self(),
        [{login, "guest"}, {passcode, "guest"}]),
    {ok, _} = rfc6455_client:open(WS),
    ok = raw_send(WS, "CONNECT", [{"login", "bad"}, {"passcode", "bad"}]),
    {<<"CONNECTED">>, _, <<>>} = raw_recv(WS),
    {close, _} = rfc6455_client:close(WS),

    %% Confirm that if no Authorization header is provided,
    %% the default STOMP plugin credentials are used. We
    %% expect an error because the default credentials are
    %% left undefined.
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
                                      application, set_env,
                                      [rabbitmq_stomp, default_user,
                                        [{login, "bad-default"}, {passcode, "bad-default"}]
                                      ]),

Protocol = ?config(protocol, Config),
    WS2 = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS2),
    ok = raw_send(WS2, "CONNECT", [{"login", "bad"}, {"passcode", "bad"}]),
    {<<"ERROR">>, _, _} = raw_recv(WS2),
    {close, _} = rfc6455_client:close(WS2),

    %% Confirm that we can connect if the default STOMP
    %% credentials are used.
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
                                      application, set_env,
                                      [rabbitmq_stomp, default_user,
                                        [{login, "guest"}, {passcode, "guest"}]
                                      ]),

Protocol = ?config(protocol, Config),
    WS3 = rfc6455_client:new(Protocol ++ "://127.0.0.1:" ++ PortStr ++ "/ws", self()),
    {ok, _} = rfc6455_client:open(WS3),
    ok = raw_send(WS3, "CONNECT", [{"login", "bad"}, {"passcode", "bad"}]),
    {<<"CONNECTED">>, _, <<>>} = raw_recv(WS3),
    {close, _} = rfc6455_client:close(WS3),

    ok.

wss_http2(Config) ->
    {ok, _} = application:ensure_all_started(gun),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_web_stomp_tls),
    {ok, ConnPid} = gun:open("localhost", Port, #{
        transport => tls,
        tls_opts => [{verify, verify_none}],
        protocols => [http2],
        http2_opts => #{notify_settings_changed => true},
        ws_opts => #{protocols => [{<<"v12.stomp">>, gun_ws_h}]}
    }),
    {ok, http2} = gun:await_up(ConnPid),
    {notify, settings_changed, #{enable_connect_protocol := true}}
        = gun:await(ConnPid, undefined),
    User = atom_to_binary(?FUNCTION_NAME),
    ok = rabbit_ct_broker_helpers:add_user(Config, User),
    try
        ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, <<"/">>),
        Connect = fun() ->
                          Ref = gun:ws_upgrade(ConnPid, "/ws", []),
                          {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, Ref),
                          Frame = stomp:marshal("CONNECT", [{"login", binary_to_list(User)},
                                                           {"passcode", binary_to_list(User)}]),
                          gun:ws_send(ConnPid, Ref, {text, Frame}),
                          {ws, {text, P}} = gun:await(ConnPid, Ref),
                          {<<"CONNECTED">>, _, <<>>} = stomp:unmarshal(P)
                  end,
        Connect(),
        Connect(),
        [#tracked_connection{name = Name, pid = A}, #tracked_connection{name = Name, pid = B}] =
            rabbit_ct_broker_helpers:rpc(Config, rabbit_connection_tracking, list_of_user, [User]),
        ?assertNotEqual(A, B)
    after
        gun:close(ConnPid),
        ok = rabbit_ct_broker_helpers:delete_user(Config, User)
    end.

wss_http2_send_buffer_soft_limit(Config) ->
    wss_http2_send_buffer_limit(Config, max_stream_buffer_size, 2000).

wss_http2_send_buffer_hard_limit(Config) ->
    wss_http2_send_buffer_limit(Config, max_connection_buffer_size, 60_000).

wss_http2_send_buffer_limit(Config, Limit, Grace) ->
    {ok, _} = application:ensure_all_started(gun),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_web_stomp_tls),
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
    {ok, 30_000 = Timeout} = rabbit_ct_broker_helpers:rpc(Config, 0, application, get_env, [rabbitmq_web_stomp, stream_buffer_full_timeout]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_web_stomp, stream_buffer_full_timeout, Grace]),
    try
        {ok, ConnPid} = gun:open("localhost", Port, #{
            transport => tls,
            tls_opts => [{verify, verify_none}],
            protocols => [http2],
            http2_opts => #{notify_settings_changed => true,
                            initial_stream_window_size => 0},
            ws_opts => #{protocols => [{<<"v12.stomp">>, gun_ws_h}]}
        }),
        {ok, http2} = gun:await_up(ConnPid),
        {notify, settings_changed, #{enable_connect_protocol := true}}
            = gun:await(ConnPid, undefined),
        StreamRef = gun:ws_upgrade(ConnPid, "/ws", []),
        {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, StreamRef),
        Publish = {text, stomp:marshal("SEND", [{"destination", "/topic/t"}], binary:copy(<<"x">>, 100))},
        gun:ws_send(ConnPid, StreamRef, [{text, stomp:marshal("CONNECT", [{"login","guest"}, {"passcode", "guest"}])},
                                         {text, stomp:marshal("SUBSCRIBE", [{"destination", "/topic/t"}, {"id", "1"}])}]),
        T0 = erlang:monotonic_time(millisecond),
        {error, {stream_error, {stream_error, internal_error, _}}} = publish_until_reset(ConnPid, StreamRef, Publish, 30),
        case Limit of
            max_stream_buffer_size -> ?assert(erlang:monotonic_time(millisecond) - T0 >= Grace);
            max_connection_buffer_size -> ok
        end,
        StreamRef2 = gun:ws_upgrade(ConnPid, "/ws", []),
        {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, StreamRef2),
        ConnProcs = [Proc || Ref <- Refs,
                             Sup <- rabbit_ct_broker_helpers:rpc(Config, 0, ranch, procs, [Ref, connections]),
                             {cowboy_tls, Proc, worker, _} <- rabbit_ct_broker_helpers:rpc(
                                                                Config, 0, supervisor, which_children, [Sup])],
        ?assertNotEqual([], ConnProcs),
        [begin
             true = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, garbage_collect, [Proc]),
             {memory, Mem} = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, process_info, [Proc, memory]),
             ?assert(Mem < 200_000)
         end || Proc <- ConnProcs],
        ok = gun:close(ConnPid)
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_web_stomp, stream_buffer_full_timeout, Timeout]),
        [ok = rabbit_ct_broker_helpers:rpc(Config, 0, ranch, set_protocol_options, [Ref, O]) || {Ref, O} <- Opts]
    end.

wss_http2_backlog(Config) ->
    Connect = {text, stomp:marshal("CONNECT", [{"login","guest"}, {"passcode", "guest"}])},
    Send = stomp:marshal("SEND", [{"destination", "/queue/backlog"}], binary:copy(<<"x">>, 50_000)),
    {ConnPid1, StreamRef1} = open_wss_http2(Config),
    gun:ws_send(ConnPid1, StreamRef1,
                [Connect | lists:duplicate(799, {text, Send})] ++
                [{text, stomp:marshal("SEND", [{"destination", "/queue/backlog"}, {"receipt", "r"}], <<>>)}]),
    {ws, {text, <<"CONNECTED", _/binary>>}} = gun:await(ConnPid1, StreamRef1),
    {ws, {text, <<"RECEIPT", _/binary>>}} = gun:await(ConnPid1, StreamRef1, 30_000),
    ok = gun:close(ConnPid1),

    {ConnPid2, StreamRef2} = open_wss_http2(Config),
    gun:ws_send(ConnPid2, StreamRef2,
                [Connect,
                 {text, stomp:marshal("SUBSCRIBE", [{"destination", "/queue/backlog"}, {"id", "1"}, {"ack", "auto"}])}]),
    {ws, {text, <<"CONNECTED", _/binary>>}} = gun:await(ConnPid2, StreamRef2),
    [{ws, {text, <<"MESSAGE", _/binary>>}} = gun:await(ConnPid2, StreamRef2, 10_000) || _ <- lists:seq(1, 800)],
    ok = gun:close(ConnPid2).

wss_http2_closed_before_login(Config) ->
    {ConnPid, StreamRef} = open_wss_http2(Config, #{initial_stream_window_size => 0}),
    gun:ws_send(ConnPid, StreamRef, lists:duplicate(5, {ping, <<0:1000>>}) ++ [close]),
    {error, {stream_error, {stream_error, internal_error, _}}} = gun:await(ConnPid, StreamRef, 5000),
    ok = gun:close(ConnPid).

ping_rate_limit(Config) ->
    Connect = {text, stomp:marshal("CONNECT", [{"login","guest"}, {"passcode", "guest"}])},
    {ConnPid1, StreamRef1} = open_wss_http2(Config),
    gun:ws_send(ConnPid1, StreamRef1, lists:duplicate(10, ping) ++ [Connect]),
    {ws, {text, P1}} = gun:await(ConnPid1, StreamRef1),
    {<<"CONNECTED">>, _, <<>>} = stomp:unmarshal(P1),
    ok = gun:close(ConnPid1),

    {ConnPid2, StreamRef2} = open_wss_http2(Config),
    gun:ws_send(ConnPid2, StreamRef2, Connect),
    {ws, {text, P2}} = gun:await(ConnPid2, StreamRef2),
    {<<"CONNECTED">>, _, <<>>} = stomp:unmarshal(P2),
    gun:ws_send(ConnPid2, StreamRef2, lists:duplicate(30, ping)),
    {ws, {close, 1002, _}} = gun:await(ConnPid2, StreamRef2),
    ok = gun:close(ConnPid2).

publish_until_reset(ConnPid, StreamRef, Publish, N) when N > 0 ->
    gun:ws_send(ConnPid, StreamRef, lists:duplicate(20, Publish)),
    case gun:await(ConnPid, StreamRef, 1000) of
        {error, timeout} -> publish_until_reset(ConnPid, StreamRef, Publish, N - 1);
        Other -> Other
    end.

frames_before_login(Config) ->
    {ConnPid, StreamRef} = open_wss_http2(Config),
    Send = stomp:marshal("SEND", [{"destination", "/queue/test"}], <<>>),
    gun:ws_send(ConnPid, StreamRef, {text, lists:duplicate(101, Send)}),
    100 = count_errors_until_close(ConnPid, StreamRef, 0),
    ok = gun:close(ConnPid).

count_errors_until_close(ConnPid, StreamRef, N) ->
    case gun:await(ConnPid, StreamRef) of
        {ws, {text, P}} ->
            {<<"ERROR">>, _, _} = stomp:unmarshal(P),
            count_errors_until_close(ConnPid, StreamRef, N + 1);
        {ws, {close, 1002, _}} ->
            N
    end.

open_wss_http2(Config) ->
    open_wss_http2(Config, #{}).

open_wss_http2(Config, Http2Opts) ->
    {ok, _} = application:ensure_all_started(gun),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_web_stomp_tls),
    {ok, ConnPid} = gun:open("localhost", Port, #{
        transport => tls,
        tls_opts => [{verify, verify_none}],
        protocols => [http2],
        http2_opts => Http2Opts#{notify_settings_changed => true},
        ws_opts => #{protocols => [{<<"v12.stomp">>, gun_ws_h}]}
    }),
    {ok, http2} = gun:await_up(ConnPid),
    {notify, settings_changed, #{enable_connect_protocol := true}}
        = gun:await(ConnPid, undefined),
    StreamRef = gun:ws_upgrade(ConnPid, "/ws", []),
    {upgrade, [<<"websocket">>], _} = gun:await(ConnPid, StreamRef),
    {ConnPid, StreamRef}.
