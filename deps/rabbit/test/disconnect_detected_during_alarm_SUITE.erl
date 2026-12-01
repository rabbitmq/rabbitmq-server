%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(disconnect_detected_during_alarm_SUITE).

-include_lib("amqp_client/include/amqp_client.hrl").

-compile(export_all).

all() ->
    [
      {group, disconnect_detected_during_alarm},
      {group, exit_on_close}
    ].

groups() ->
    Tests = [
             disconnect_detected_during_alarm,
             disconnect_detected_during_alarm_tls
            ],
    [
      %% Test previously executed with the multi-node target.
      {disconnect_detected_during_alarm, [], Tests},
      {exit_on_close, [], Tests}
    ].

group(_) ->
    [].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config,
                                           [
                                            {rmq_nodename_suffix, Group},
                                            {rmq_nodes_count, 1}
                                           ]),
    Config2 = case Group of
                  exit_on_close ->
                      rabbit_ct_helpers:merge_app_env(
                        Config1,
                        {rabbit, [{tcp_listen_options,
                                   [{backlog,       128},
                                    {nodelay,       true},
                                    {linger,        {true, 0}},
                                    {exit_on_close, true}]}]});
                  _ ->
                      Config1
              end,
    rabbit_ct_helpers:run_steps(Config2,
                                rabbit_ct_broker_helpers:setup_steps() ++
                                    rabbit_ct_client_helpers:setup_steps()).

end_per_group(_Group, Config) ->
    rabbit_ct_helpers:run_steps(Config,
                                rabbit_ct_client_helpers:teardown_steps() ++
                                    rabbit_ct_broker_helpers:teardown_steps()).

end_per_group1(_, Config) ->
    Config.

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_broker_helpers:close_all_connections(Config, 0, <<"end_per_testcase">>),
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% ---------------------------------------------------------------------------
%% Testcase
%% ---------------------------------------------------------------------------

disconnect_detected_during_alarm(Config) ->
    disconnect_detected_during_alarm(Config, tcp_port_amqp, none).

disconnect_detected_during_alarm_tls(Config) ->
    CertsDir = rabbit_ct_helpers:get_config(Config, rmq_certsdir),
    SslOptions = [{cacertfile, filename:join([CertsDir, "testca", "cacert.pem"])},
                  {certfile, filename:join([CertsDir, "client", "cert.pem"])},
                  {keyfile, filename:join([CertsDir, "client", "key.pem"])},
                  {verify, verify_none}],
    disconnect_detected_during_alarm(Config, tcp_port_amqp_tls, SslOptions).

disconnect_detected_during_alarm(Config, PortKey, SslOptions) ->
    A = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    %% Set a low memory high watermark.
    rabbit_ct_broker_helpers:rabbitmqctl(Config, A,
      ["set_vm_memory_high_watermark", "0.000000001"]),

    %% Open a connection and a channel.
    Port = rabbit_ct_broker_helpers:get_node_config(Config, A, PortKey),
    Heartbeat = 1,
    {ok, Conn} = amqp_connection:start(
      #amqp_params_network{port = Port,
                           heartbeat = Heartbeat,
                           ssl_options = SslOptions}),
    {ok, Ch} = amqp_connection:open_channel(Conn),

    amqp_connection:register_blocked_handler(Conn, self()),
    Publish = #'basic.publish'{routing_key = <<"nowhere-to-go">>},
    amqp_channel:cast(Ch, Publish, #amqp_msg{payload = <<"foobar">>}),
    receive
        % Check that connection was indeed blocked
        #'connection.blocked'{} -> ok
    after
        30_000 -> exit(connection_was_not_blocked)
    end,

    ListConnections =
        fun() ->
            rpc:call(A, rabbit_networking, connection_info_all, [[state]])
        end,
    [SingleConn] = ListConnections(),
    blocked = rabbit_misc:pget(state, SingleConn),

    %% Connection is blocked, now we should forcefully kill it
    {'EXIT', _} = (catch amqp_connection:close(Conn, 10)),

    rabbit_ct_helpers:await_condition(fun() -> ListConnections() =:= [] end),

    passed.
