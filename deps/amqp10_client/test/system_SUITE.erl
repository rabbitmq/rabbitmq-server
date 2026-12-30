%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(system_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-include_lib("amqp10_common/include/amqp10_framing.hrl").
-include_lib("amqp10_common/include/amqp10_types.hrl").

-compile([export_all, nowarn_export_all]).

-define(TIMEOUT, 30000).

suite() ->
    [{timetrap, {minutes, 4}}].

all() ->
    [
     {group, rabbitmq},
     {group, rabbitmq_strict},
     {group, activemq},
     {group, activemq_no_anon},
     {group, mock}
    ].

groups() ->
    [
     {rabbitmq, [], shared() ++ [notify_with_performative]},
     {activemq, [], shared()},
     {rabbitmq_strict, [], [
                            basic_roundtrip_tls,
                            roundtrip_tls_global_config,
                            open_connection_plain_sasl,
                            open_connection_plain_sasl_failure,
                            open_connection_plain_sasl_parse_uri
                           ]},
     {activemq_no_anon, [],
      [
       open_connection_plain_sasl,
       open_connection_plain_sasl_parse_uri,
       open_connection_plain_sasl_failure
      ]},
      {azure, [],
      [
       basic_roundtrip_service_bus,
       filtered_roundtrip_service_bus
      ]},
     {mock, [], [
                 insufficient_credit,
                 open_refused,
                 attach_refused,
                 incoming_heartbeat,
                 multi_transfer_without_delivery_id,
                 multi_transfer_max_message_size_exceeded,
                 multi_transfer_aborted,
                 multi_transfer_on_sender_link,
                 aborted_transfer_on_sender_link,
                 frame_size_too_small_rejected,
                 max_frame_size_exceeded_rejected,
                 disposition_large_range_settles_outgoing,
                 link_credit_max,
                 drain_with_nothing_available,
                 connect_timeout,
                 handshake_owner_down,
                 sasl_failure_peer_keeps_socket_open,
                 sasl_failure_peer_closes_socket
                ]}
    ].

shared() ->
    [
     open_close_connection,
     basic_roundtrip,
     early_transfer,
     split_transfer,
     transfer_unsettled,
     subscribe,
     subscribe_with_auto_flow_settled,
     subscribe_with_auto_flow_unsettled,
     outgoing_heartbeat,
     roundtrip_large_messages,
     transfer_id_vs_delivery_id
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config,
      [
       fun start_amqp10_client_app/1
      ]).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(
      Config,
      [
       fun stop_amqp10_client_app/1
      ]).

start_amqp10_client_app(Config) ->
    ?assertMatch({ok, _}, application:ensure_all_started(amqp10_client)),
    Config.

stop_amqp10_client_app(Config) ->
    ok = application:stop(amqp10_client),
    Config.

%% -------------------------------------------------------------------
%% Groups.
%% -------------------------------------------------------------------

init_per_group(rabbitmq, Config0) ->
    Config = rabbit_ct_helpers:set_config(Config0, {sasl, anon}),
    Config1 = rabbit_ct_helpers:merge_app_env(Config,
                                              [{rabbit,
                                                [{max_message_size, 134217728}]}]),
    rabbit_ct_helpers:run_steps(Config1, rabbit_ct_broker_helpers:setup_steps());

init_per_group(rabbitmq_strict, Config0) ->
    Config = rabbit_ct_helpers:set_config(Config0,
                                          {sasl, {plain, <<"guest">>, <<"guest">>}}),
    Config1 = rabbit_ct_helpers:merge_app_env(Config,
                                              [{rabbit,
                                                [{anonymous_login_user, none},
                                                 {max_message_size, 134217728}]}]),
    rabbit_ct_helpers:run_steps(Config1, rabbit_ct_broker_helpers:setup_steps());

init_per_group(activemq, Config0) ->
    Config = rabbit_ct_helpers:set_config(Config0, {sasl, anon}),
    rabbit_ct_helpers:run_steps(Config,
                                activemq_ct_helpers:setup_steps("activemq.xml"));
init_per_group(activemq_no_anon, Config0) ->
    Config = rabbit_ct_helpers:set_config(
               Config0, {sasl, {plain, <<"user">>, <<"password">>}}),
    rabbit_ct_helpers:run_steps(Config,
                                activemq_ct_helpers:setup_steps("activemq_no_anon.xml"));
init_per_group(azure, Config) ->
    rabbit_ct_helpers:set_config(Config,
                                        [
                                         {sb_endpoint, os:getenv("SB_ENDPOINT")},
                                         {sb_keyname, to_bin(os:getenv("SB_KEYNAME"))},
                                         {sb_key, to_bin(os:getenv("SB_KEY"))},
                                         {sb_port, 5671}
                                        ]);
init_per_group(mock, Config) ->
    rabbit_ct_helpers:set_config(Config, [{mock_port, 25000},
                                          {mock_host, "localhost"},
                                          {sasl, none}
                                         ]).
end_per_group(rabbitmq, Config) ->
    rabbit_ct_helpers:run_steps(Config, rabbit_ct_broker_helpers:teardown_steps());
end_per_group(rabbitmq_strict, Config) ->
    rabbit_ct_helpers:run_steps(Config, rabbit_ct_broker_helpers:teardown_steps());
end_per_group(activemq, Config) ->
    rabbit_ct_helpers:run_steps(Config, activemq_ct_helpers:teardown_steps());
end_per_group(activemq_no_anon, Config) ->
    rabbit_ct_helpers:run_steps(Config, activemq_ct_helpers:teardown_steps());
end_per_group(_, Config) ->
    Config.

%% -------------------------------------------------------------------
%% Test cases.
%% -------------------------------------------------------------------

init_per_testcase(_Test, Config) ->
    case lists:keyfind(mock_port, 1, Config) of
        {_, Port} ->
            M = mock_server:start(Port),
            rabbit_ct_helpers:set_config(Config, {mock_server, M});
        _ -> Config
    end.

end_per_testcase(_Test, Config) ->
    case lists:keyfind(mock_server, 1, Config) of
        {_, M} -> mock_server:stop(M);
        _ -> Config
    end.

%% -------------------------------------------------------------------

open_close_connection(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    %% an address list
    OpnConf = #{addresses => [Hostname],
                port => Port,
                notify => self(),
                container_id => <<"open_close_connection_container">>,
                sasl => ?config(sasl, Config)},
    {ok, Connection} = amqp10_client:open_connection(Hostname, Port),
    {ok, Connection2} = amqp10_client:open_connection(OpnConf),
    receive
        {amqp10_event, {connection, Connection2, opened}} -> ok
    after ?TIMEOUT -> exit(connection_timeout)
    end,
    ok = amqp10_client:close_connection(Connection2),
    ok = amqp10_client:close_connection(Connection).

open_connection_plain_sasl(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    %% single address
    OpnConf = #{address => Hostname,
                port => Port,
                notify => self(),
                container_id => <<"open_connection_plain_sasl_container">>,
                sasl =>  ?config(sasl, Config)},
    {ok, Connection} = amqp10_client:open_connection(OpnConf),
    receive
        {amqp10_event, {connection, Connection, opened}} -> ok
    after ?TIMEOUT -> exit(connection_timeout)
    end,
    ok = amqp10_client:close_connection(Connection).

open_connection_plain_sasl_parse_uri(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    Uri = case ?config(sasl, Config) of
              anon ->
                  lists:flatten(
                    io_lib:format("amqp://~ts:~b", [Hostname, Port]));
              {plain, Usr, Pwd} ->
                  lists:flatten(
                    io_lib:format("amqp://~ts:~ts@~ts:~b?sasl=plain",
                                  [Usr, Pwd, Hostname, Port]))
          end,

    {ok, ParsedConf} = amqp10_client:parse_uri(Uri),
    OpnConf = maps:merge(#{notify => self(),
                           container_id => <<"open_connection_plain_sasl_parse_uri_container">>},
                         ParsedConf),
    {ok, Connection} = amqp10_client:open_connection(OpnConf),
    receive
        {amqp10_event, {connection, Connection, opened}} -> ok
    after ?TIMEOUT -> exit(connection_timeout)
    end,
    ok = amqp10_client:close_connection(Connection).

open_connection_plain_sasl_failure(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    OpnConf = #{address => Hostname,
                port => Port,
                notify => self(),
                container_id => <<"open_connection_plain_sasl_container">>,
                % anonymous access is not allowed
                sasl => {plain, <<"WORNG">>, <<"WARBLE">>}},
    {ok, Connection} = amqp10_client:open_connection(OpnConf),
    receive
        {amqp10_event, {connection, Connection,
                        {closed, sasl_auth_failure}}} -> ok;
        % some implementation may simply close the tcp_connection
        {amqp10_event, {connection, Connection, {closed, shutdown}}} -> ok

    after ?TIMEOUT ->
              ct:pal("Connection process is alive? = ~tp~n",
                     [erlang:is_process_alive(Connection)]),
              exit(connection_timeout)
    end,
    ok = amqp10_client:close_connection(Connection).

basic_roundtrip(Config) ->
    application:start(sasl),
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    OpenConf = #{address => Hostname, port => Port, sasl => anon},
    roundtrip(Config, OpenConf, ?FUNCTION_NAME).

basic_roundtrip_tls(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp_tls),
    CACertFile = ?config(rmq_certsdir, Config) ++ "/testca/cacert.pem",
    CertFile = ?config(rmq_certsdir, Config) ++ "/client/cert.pem",
    KeyFile = ?config(rmq_certsdir, Config) ++ "/client/key.pem",
    OpnConf = #{address => Hostname,
                port => Port,
                tls_opts => {secure_port, [{cacertfile, CACertFile},
                                           {certfile, CertFile},
                                           {keyfile, KeyFile}]},
                notify => self(),
                container_id => <<"open_connection_tls_container">>,
                sasl => ?config(sasl, Config)},
    roundtrip(Config, OpnConf, ?FUNCTION_NAME).

%% ssl option validation fails if verify_peer is enabled without cacerts.
%% Test that cacertfile option takes effect taken from the application env.
roundtrip_tls_global_config(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp_tls),
    CACertFile = ?config(rmq_certsdir, Config) ++ "/testca/cacert.pem",
    CertFile = ?config(rmq_certsdir, Config) ++ "/client/cert.pem",
    KeyFile = ?config(rmq_certsdir, Config) ++ "/client/key.pem",
    ok = application:set_env(amqp10_client, ssl_options, [{cacertfile, CACertFile},
                                                          {certfile, CertFile},
                                                          {keyfile, KeyFile}]),
    OpnConf = #{address => Hostname,
                port => Port,
                tls_opts => {secure_port, [{verify, verify_peer}]},
                notify => self(),
                container_id => <<"open_connection_tls_container">>,
                sasl => ?config(sasl, Config)},
    roundtrip(Config, OpnConf, ?FUNCTION_NAME),
    application:unset_env(amqp10_client, ssl_options).

service_bus_config(Config, ContainerId) ->
    Hostname = ?config(sb_endpoint, Config),
    Port = ?config(sb_port, Config),
    User = ?config(sb_keyname, Config),
    Password = ?config(sb_key, Config),
    #{address => Hostname,
      hostname => to_bin(Hostname),
      port => Port,
      tls_opts => {secure_port, [{versions, ['tlsv1.1']}]},
      notify => self(),
      container_id => ContainerId,
      sasl => {plain, User, Password}}.

basic_roundtrip_service_bus(Config) ->
    roundtrip(Config, service_bus_config(Config, <<"basic_roundtrip_service_bus">>), ?FUNCTION_NAME).

filtered_roundtrip_service_bus(Config) ->
    filtered_roundtrip(Config, service_bus_config(Config, <<"filtered_roundtrip_service_bus">>), ?FUNCTION_NAME).

roundtrip_large_messages(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    OpenConf = #{address => Hostname, port => Port, sasl => anon},

    DataKb = rand:bytes(1024),
    DataMb = rand:bytes(1024 * 1024),
    Data8Mb = rand:bytes(8 * 1024 * 1024),
    Data64Mb = rand:bytes(64 * 1024 * 1024),
    ok = roundtrip(Config, OpenConf, roundtrip_large_messages_kb, DataKb),
    ok = roundtrip(Config, OpenConf, roundtrip_large_messages_mb, DataMb),
    ok = roundtrip(Config, OpenConf, roundtrip_large_messages_8mb, Data8Mb),
    ok = roundtrip(Config, OpenConf, roundtrip_large_messages_64mb, Data64Mb).

roundtrip(Config, OpenConf, FnName) ->
    roundtrip(Config, OpenConf, FnName, <<"banana">>).

roundtrip(Config, OpenConf, FnName, Body) ->
    {ok, Connection} = amqp10_client:open_connection(OpenConf),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = atom_to_binary(FnName),
    Address = declare_queue(Config, QName),
    {ok, Sender} = amqp10_client:attach_sender_link(
                     Session, <<"banana-sender">>, Address, settled, unsettled_state),
    await_link(Sender, credited, link_credit_timeout),

    Now = os:system_time(millisecond),
    Props = #{creation_time => Now,
              message_id => <<"my message ID">>,
              correlation_id => <<"my correlation ID">>,
              content_type => <<"my content type">>,
              content_encoding => <<"my content encoding">>,
              group_id => <<"my group ID">>},
    Msg0 = amqp10_msg:new(<<"my-tag">>, Body, true),
    Msg1 = amqp10_msg:set_application_properties(#{"a_key" => "a_value"}, Msg0),
    Msg2 = amqp10_msg:set_properties(Props, Msg1),
    Msg = amqp10_msg:set_message_annotations(#{<<"x-key 1">> => "value 1",
                                               <<"x-key 2">> => "value 2"}, Msg2),
    ok = amqp10_client:send_msg(Sender, Msg),
    ok = amqp10_client:detach_link(Sender),
    await_link(Sender, {detached, normal}, link_detach_timeout),

    {error, link_not_found} = amqp10_client:detach_link(Sender),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"banana-receiver">>, Address, settled, unsettled_state),
    {ok, OutMsg} = amqp10_client:get_msg(Receiver, 4 * 60_000),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),

    % ct:pal(?LOW_IMPORTANCE, "roundtrip message Out: ~tp~nIn: ~tp~n", [OutMsg, Msg]),
    ?assertMatch(Props, amqp10_msg:properties(OutMsg)),
    ?assertEqual(#{<<"a_key">> => <<"a_value">>}, amqp10_msg:application_properties(OutMsg)),
    ?assertMatch(#{<<"x-key 1">> := <<"value 1">>,
                   <<"x-key 2">> := <<"value 2">>}, amqp10_msg:message_annotations(OutMsg)),
    ?assertEqual([Body], amqp10_msg:body(OutMsg)),
    ok.

filtered_roundtrip(Config, OpenConf, FnName) ->
    filtered_roundtrip(Config, OpenConf, FnName, <<"banana">>).

filtered_roundtrip(Config, OpenConf, FnName, Body) ->
    {ok, Connection} = amqp10_client:open_connection(OpenConf),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = atom_to_binary(FnName),
    Address = declare_queue(Config, QName),
    {ok, Sender} = amqp10_client:attach_sender_link(Session,
                                                    <<"default-sender">>,
                                                    Address,
                                                    settled,
                                                    unsettled_state),
    await_link(Sender, credited, link_credit_timeout),

    Now = os:system_time(millisecond),
    Props1 = #{creation_time => Now},
    Msg1 = amqp10_msg:set_properties(Props1, amqp10_msg:new(<<"msg-1-tag">>, Body, true)),
    ok = amqp10_client:send_msg(Sender, Msg1),

    {ok, DefaultReceiver} = amqp10_client:attach_receiver_link(Session,
                                                        <<"default-receiver">>,
                                                        Address,
                                                        settled,
                                                        unsettled_state),
    ok = amqp10_client:send_msg(Sender, Msg1),
    {ok, OutMsg1} = amqp10_client:get_msg(DefaultReceiver, 60_000 * 4),
    ?assertEqual(<<"msg-1-tag">>, amqp10_msg:delivery_tag(OutMsg1)),

    timer:sleep(5 * 1000),

    Now2 = os:system_time(millisecond),
    Props2 = #{creation_time => Now2 - 1000},
    Msg2 = amqp10_msg:set_properties(Props2, amqp10_msg:new(<<"msg-2-tag">>, Body, true)),
    Now2Binary = integer_to_binary(Now2),

    ok = amqp10_client:send_msg(Sender, Msg2),

    {ok, FilteredReceiver} = amqp10_client:attach_receiver_link(Session,
                                                        <<"filtered-receiver">>,
                                                        Address,
                                                        settled,
                                                        unsettled_state,
                                                        #{<<"apache.org:selector-filter:string">> => <<"amqp.annotation.x-opt-enqueuedtimeutc > ", Now2Binary/binary>>}),

    {ok, OutMsg2} = amqp10_client:get_msg(DefaultReceiver, 60_000 * 4),
    ?assertEqual(<<"msg-2-tag">>, amqp10_msg:delivery_tag(OutMsg2)),

    {ok, OutMsgFiltered} = amqp10_client:get_msg(FilteredReceiver, 60_000 * 4),
    ?assertEqual(<<"msg-2-tag">>, amqp10_msg:delivery_tag(OutMsgFiltered)),

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ok.

%% Assert that implementations respect the difference between transfer-id and delivery-id.
transfer_id_vs_delivery_id(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    OpenConf = #{address => Hostname, port => Port, sasl => anon},

    {ok, Connection} = amqp10_client:open_connection(OpenConf),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = <<"test1">>,
    Address = declare_queue(Config, QName),
    {ok, Sender} = amqp10_client:attach_sender_link(
                     Session, <<"banana-sender">>, Address, settled, unsettled_state),
    await_link(Sender, credited, link_credit_timeout),

    P0 = binary:copy(<<0>>, 8_000_000),
    P1 = <<P0/binary, 1>>,
    P2 = <<P0/binary, 2>>,
    Msg1 = amqp10_msg:new(<<"tag 1">>, P1, true),
    Msg2 = amqp10_msg:new(<<"tag 2">>, P2, true),
    ok = amqp10_client:send_msg(Sender, Msg1),
    ok = amqp10_client:send_msg(Sender, Msg2),
    ok = amqp10_client:detach_link(Sender),
    await_link(Sender, {detached, normal}, link_detach_timeout),

    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"banana-receiver">>, Address, settled, unsettled_state),
    {ok, RcvMsg1} = amqp10_client:get_msg(Receiver, 60_000 * 4),
    {ok, RcvMsg2} = amqp10_client:get_msg(Receiver, 60_000 * 4),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),

    ?assertEqual([P1], amqp10_msg:body(RcvMsg1)),
    ?assertEqual([P2], amqp10_msg:body(RcvMsg2)),
    %% Despite many transfers, there were only 2 deliveries.
    %% Therefore, delivery-id should have been increased by just 1.
    ?assertEqual(serial_number:add(amqp10_msg:delivery_id(RcvMsg1), 1),
                 amqp10_msg:delivery_id(RcvMsg2)).

notify_with_performative(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),

    OpenConf = #{?FUNCTION_NAME => true,
                 address => Hostname,
                 port => Port,
                 sasl => anon},

    {ok, Connection} = amqp10_client:open_connection(OpenConf),
    receive {amqp10_event, {connection, Connection, {opened, #'v1_0.open'{}}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_event, ?LINE})
    end,

    {ok, Session1} = amqp10_client:begin_session(Connection),
    receive {amqp10_event, {session, Session1, {begun, #'v1_0.begin'{}}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_event, ?LINE})
    end,

    {ok, Sender1} = amqp10_client:attach_sender_link(Session1, <<"sender 1">>, <<"/exchanges/amq.fanout">>),
    receive {amqp10_event, {link, Sender1, {attached, #'v1_0.attach'{}}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_event, ?LINE})
    end,

    ok = amqp10_client:detach_link(Sender1),
    receive {amqp10_event, {link, Sender1, {detached, #'v1_0.detach'{}}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_event, ?LINE})
    end,

    ok = amqp10_client:end_session(Session1),
    receive {amqp10_event, {session, Session1, {ended, #'v1_0.end'{}}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_event, ?LINE})
    end,

    %% Test that the amqp10_client:*_sync functions work.
    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender2} = amqp10_client:attach_sender_link_sync(Session2, <<"sender 2">>, <<"/exchanges/amq.fanout">>),
    ok = amqp10_client:detach_link(Sender2),
    ok = amqp10_client:end_session(Session2),
    flush(),

    ok = amqp10_client:close_connection(Connection),
    receive {amqp10_event, {connection, Connection, {closed, #'v1_0.close'{}}}} -> ok
    after ?TIMEOUT -> ct:fail({missing_event, ?LINE})
    end.

% a message is sent before the link attach is guaranteed to
% have completed and link credit granted
% also queue a link detached immediately after transfer
early_transfer(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Connection} = amqp10_client:open_connection(Hostname, Port),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = <<"test">>,
    Address = declare_queue(Config, QName),
    {ok, Sender} = amqp10_client:attach_sender_link(Session,
                                                    <<"early-transfer">>,
                                                    Address),

    Msg = amqp10_msg:new(<<"my-tag">>, <<"banana">>, true),
    %% The link may or may not be fully attached by now depending on timing.
    case amqp10_client:send_msg(Sender, Msg) of
        {error, half_attached} -> ok;
        ok -> ok
    end,
    await_link(Sender, credited, credited_timeout),
    ok = amqp10_client:detach_link(Sender),
    %% Attach then immediately detach. If the link attaches fast enough,
    %% detach succeeds; otherwise we get {error, half_attached}.
    LinkName = <<"early-transfer2">>,
    {ok, Sender2} = amqp10_client:attach_sender_link(Session, LinkName,
                                                    Address),
    case amqp10_client:detach_link(Sender2) of
        {error, half_attached} ->
            await_link(Sender2, credited, credited_timeout);
        ok ->
            ok
    end,
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ok.

split_transfer(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    Conf = #{address => Hostname,
             port => Port,
             max_frame_size => 1024,
             sasl => ?config(sasl, Config)},
    {ok, Connection} = amqp10_client:open_connection(Conf),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = <<"test">>,
    Address = declare_queue(Config, QName),
    Data = list_to_binary(string:chars(64, 2000)),
    {ok, Sender} = amqp10_client:attach_sender_link_sync(Session,
                                                         <<"data-sender">>,
                                                         Address),
    Msg = amqp10_msg:new(<<"my-tag">>, Data, true),
    ok = amqp10_client:send_msg(Sender, Msg),
    {ok, Receiver} = amqp10_client:attach_receiver_link(Session,
                                                        <<"data-receiver">>,
                                                        Address),
    {ok, OutMsg} = amqp10_client:get_msg(Receiver),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ?assertEqual([Data], amqp10_msg:body(OutMsg)).

transfer_unsettled(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    Conf = #{address => Hostname, port => Port,
             sasl => ?config(sasl, Config)},
    {ok, Connection} = amqp10_client:open_connection(Conf),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = <<"test">>,
    Address = declare_queue(Config, QName),
    Data = list_to_binary(string:chars(64, 1000)),
    {ok, Sender} = amqp10_client:attach_sender_link_sync(Session,
                                                         <<"data-sender">>,
                                                         Address, unsettled),
    await_link(Sender, credited, credited_timeout),
    DeliveryTag = <<"my-tag">>,
    Msg = amqp10_msg:new(DeliveryTag, Data, false),
    ok = amqp10_client:send_msg(Sender, Msg),
    ct:pal("test pid ~w", [self()]),
    ok = await_disposition(DeliveryTag),
    {ok, Receiver} = amqp10_client:attach_receiver_link(Session,
                                                        <<"data-receiver">>,
                                                        Address, unsettled),
    {ok, OutMsg} = amqp10_client:get_msg(Receiver),
    ok = amqp10_client:accept_msg(Receiver, OutMsg),
    {error, timeout} = amqp10_client:get_msg(Receiver, 1000),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ?assertEqual([Data], amqp10_msg:body(OutMsg)).

subscribe(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Connection} = amqp10_client:open_connection(Hostname, Port),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = atom_to_binary(?FUNCTION_NAME),
    Address = declare_queue(Config, QName),
    {ok, Sender} = amqp10_client:attach_sender_link_sync(Session,
                                                         <<"sub-sender">>,
                                                         Address),
    await_link(Sender, credited, link_credit_timeout),
    _ = publish_messages(Sender, <<"banana">>, 10),
    {ok, Receiver} = amqp10_client:attach_receiver_link(Session,
                                                        <<"sub-receiver">>,
                                                        Address, unsettled),
    ok = amqp10_client:flow_link_credit(Receiver, 10, never),
    [begin
         receive {amqp10_msg, Receiver, Msg} ->
                     ok = amqp10_client:accept_msg(Receiver, Msg)
         after ?TIMEOUT -> ct:fail(timeout)
         end
     end || _ <- lists:seq(1, 10)],
    ok = assert_no_message(Receiver),

    receive {amqp10_event, {link, Receiver, credit_exhausted}} -> ok
    after ?TIMEOUT -> flush(),
                  exit(credit_exhausted_assert)
    end,

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection).

subscribe_with_auto_flow_settled(Config) ->
    SenderSettleMode = settled,
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Connection} = amqp10_client:open_connection(Hostname, Port),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = atom_to_binary(?FUNCTION_NAME),
    Address = declare_queue(Config, QName),
    {ok, Sender} = amqp10_client:attach_sender_link_sync(Session,
                                                         <<"sub-sender">>,
                                                         Address),
    await_link(Sender, credited, link_credit_timeout),

    publish_messages(Sender, <<"banana">>, 20),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"sub-receiver">>, Address, SenderSettleMode),
    await_link(Receiver, attached, attached_timeout),

    ok = amqp10_client:flow_link_credit(Receiver, 5, 2),
    ?assertEqual(20, count_received_messages(Receiver)),

    ok = amqp10_client:detach_link(Receiver),
    ok = amqp10_client:detach_link(Sender),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection).

subscribe_with_auto_flow_unsettled(Config) ->
    SenderSettleMode = unsettled,
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Connection} = amqp10_client:open_connection(Hostname, Port),
    {ok, Session} = amqp10_client:begin_session(Connection),
    QName = atom_to_binary(?FUNCTION_NAME),
    Address = declare_queue(Config, QName),
    {ok, Sender} = amqp10_client:attach_sender_link_sync(Session,
                                                         <<"sub-sender">>,
                                                         Address),
    await_link(Sender, credited, link_credit_timeout),

    _ = publish_messages(Sender, <<"1-">>, 30),
    %% Use sender settle mode 'unsettled'.
    %% This should require us to manually settle message in order to receive more messages.
    {ok, Receiver} = amqp10_client:attach_receiver_link(Session, <<"sub-receiver-2">>, Address, SenderSettleMode),
    await_link(Receiver, attached, attached_timeout),
    ok = amqp10_client:flow_link_credit(Receiver, 5, 2),
    %% We should receive exactly 5 messages.
    [M1, _M2, M3, M4, M5] = receive_messages(Receiver, 5),
    ok = assert_no_message(Receiver),

    %% Even when we accept the first 3 messages, the number of unsettled messages has not yet fallen below 2.
    %% Therefore, the client should not yet grant more credits to the sender.
    ok = amqp10_client_session:disposition(
           Receiver, amqp10_msg:delivery_id(M1), amqp10_msg:delivery_id(M3), true, accepted),
    ok = assert_no_message(Receiver),

    %% When we accept 1 more message (the order in which we accept shouldn't matter, here we accept M5 before M4),
    %% the number of unsettled messages now falls below 2 (since only M4 is left unsettled).
    %% Therefore, the client should grant 5 credits to the sender.
    %% Therefore, we should receive 5 more messages.
    ok = amqp10_client:accept_msg(Receiver, M5),
    [_M6, _M7, _M8, _M9, M10] = receive_messages(Receiver, 5),
    ok = assert_no_message(Receiver),

    %% It shouldn't matter how we settle messages, therefore we use 'rejected' this time.
    %% Settling all in flight messages should cause us to receive exactly 5 more messages.
    ok = amqp10_client_session:disposition(
           Receiver, amqp10_msg:delivery_id(M4), amqp10_msg:delivery_id(M10), true, rejected),
    [M11, _M12, _M13, _M14, M15] = receive_messages(Receiver, 5),
    ok = assert_no_message(Receiver),

    %% Dynamically decrease link credit.
    %% Since we explicitly tell to grant 3 new credits now, we expect to receive 3 more messages.
    ok = amqp10_client:flow_link_credit(Receiver, 3, 3),
    [M16, _M17, M18] = receive_messages(Receiver, 3),
    ok = assert_no_message(Receiver),

    ok = amqp10_client_session:disposition(
           Receiver, amqp10_msg:delivery_id(M11), amqp10_msg:delivery_id(M15), true, accepted),
    %% However, the RenewWhenBelow=3 still refers to all unsettled messages.
    %% Right now we have 3 messages (M16, M17, M18) unsettled.
    ok = assert_no_message(Receiver),

    %% Settling 1 out of these 3 messages causes RenewWhenBelow to fall below 3 resulting
    %% in 3 new messages to be received.
    ok = amqp10_client:accept_msg(Receiver, M18),
    [_M19, _M20, _M21] = receive_messages(Receiver, 3),
    ok = assert_no_message(Receiver),

    ok = amqp10_client:flow_link_credit(Receiver, 3, never, true),
    [_M22, _M23, M24] = receive_messages(Receiver, 3),
    ok = assert_no_message(Receiver),

    %% Since RenewWhenBelow = never, we expect to receive no new messages despite settling.
    ok = amqp10_client_session:disposition(
           Receiver, amqp10_msg:delivery_id(M16), amqp10_msg:delivery_id(M24), true, rejected),
    ok = assert_no_message(Receiver),

    ok = amqp10_client:flow_link_credit(Receiver, 2, never, false),
    [M25, _M26] = receive_messages(Receiver, 2),
    ok = assert_no_message(Receiver),

    ok = amqp10_client:flow_link_credit(Receiver, 3, 3),
    [_M27, _M28, M29] = receive_messages(Receiver, 3),
    ok = assert_no_message(Receiver),

    ok = amqp10_client_session:disposition(
           Receiver, amqp10_msg:delivery_id(M25), amqp10_msg:delivery_id(M29), true, accepted),
    [M30] = receive_messages(Receiver, 1),
    ok = assert_no_message(Receiver),
    ok = amqp10_client:accept_msg(Receiver, M30),
    %% The sender queue is empty now.
    ok = assert_no_message(Receiver),

    ok = amqp10_client:flow_link_credit(Receiver, 3, 1),
    _ = publish_messages(Sender, <<"2-">>, 1),
    [M31] = receive_messages(Receiver, 1),
    ok = amqp10_client:accept_msg(Receiver, M31),

    %% Since function flow_link_credit/3 documents
    %%     "if RenewWhenBelow is an integer, the amqp10_client will automatically grant more
    %%     Credit to the sender when the sum of the remaining link credit and the number of
    %%     unsettled messages falls below the value of RenewWhenBelow."
    %% our expectation is that the amqp10_client has not renewed credit since the sum of
    %% remaining link credit (2) and unsettled messages (0) is 2.
    %%
    %% Therefore, when we publish another 3 messages, we expect to only receive only 2 messages!
    _ = publish_messages(Sender, <<"3-">>, 5),
    [M32, M33] = receive_messages(Receiver, 2),
    ok = assert_no_message(Receiver),

    %% When we accept both messages, the sum of the remaining link credit (0) and unsettled messages (0)
    %% falls below RenewWhenBelow=1 causing the amqp10_client to grant 3 new credits.
    ok = amqp10_client:accept_msg(Receiver, M32),
    ok = assert_no_message(Receiver),
    ok = amqp10_client:accept_msg(Receiver, M33),

    [M35, M36, M37] = receive_messages(Receiver, 3),
    ok = amqp10_client:accept_msg(Receiver, M35),
    ok = amqp10_client:accept_msg(Receiver, M36),
    ok = amqp10_client:accept_msg(Receiver, M37),
    %% The sender queue is empty now.
    ok = assert_no_message(Receiver),

    ok = amqp10_client:detach_link(Receiver),
    ok = amqp10_client:detach_link(Sender),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection).

insufficient_credit(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{name = Name,
                                             role = false,
                                             target = Target}, <<>>}) ->
                         {Ch, [#'v1_0.attach'{name = Name,
                                              handle = {uint, 99},
                                              role = true,
                                              target = Target}]}
                 end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep)],

    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"mock1-sender">>,
                                                    <<"test">>),
    await_link(Sender, attached, attached_timeout),
    Msg = amqp10_msg:new(<<"mock-tag">>, <<"banana">>, true),
    {error, insufficient_credit} = amqp10_client:send_msg(Sender, Msg),

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ok.

connect_timeout(_Config) ->
    %% A listener that accepts the TCP connection but never performs the TLS
    %% handshake, leaving the client blocked in ssl:connect/4.
    {ok, Listener} = gen_tcp:listen(0, [{active, false}]),
    {ok, Port} = inet:port(Listener),
    Cfg = #{address => "localhost",
            port => Port,
            sasl => none,
            connect_timeout => 500,
            tls_opts => {secure_port, [{verify, verify_none}]}},
    {Pid, MRef} = spawn_monitor(
                    fun() -> exit({returned, amqp10_client:open_connection(Cfg)}) end),
    receive
        {'DOWN', MRef, process, Pid, {returned, Result}} ->
            ?assertMatch({error, _}, Result);
        {'DOWN', MRef, process, Pid, Reason} ->
            ct:fail({unexpected_exit, Reason})
    after 5000 ->
            exit(Pid, kill),
            ct:fail(connect_timeout_not_honoured)
    end,
    ok = gen_tcp:close(Listener).

handshake_owner_down(_Config) ->
    {ok, Listener} = gen_tcp:listen(0, [{active, false}]),
    {ok, Port} = inet:port(Listener),
    Cfg = #{address => "localhost", port => Port, sasl => none},
    Self = self(),
    Owner = spawn(fun() ->
                          {ok, Connection} = amqp10_client:open_connection(Cfg),
                          link(Connection),
                          Self ! {connection, Connection},
                          receive stop -> ok end
                  end),
    Connection = receive {connection, C} -> C after 5000 -> ct:fail(no_connection) end,
    MRef = monitor(process, Connection),
    Owner ! stop,
    receive
        {'DOWN', MRef, process, Connection, {shutdown, owner_down}} -> ok
    after 5000 -> ct:fail(connection_still_running)
    end,
    ok = gen_tcp:close(Listener).

sasl_failure_peer_keeps_socket_open(_Config) ->
    sasl_failure_frees_connection_processes(false).

sasl_failure_peer_closes_socket(_Config) ->
    sasl_failure_frees_connection_processes(true).

sasl_failure_frees_connection_processes(PeerCloses) ->
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}]),
    {ok, Port} = inet:port(Listener),
    Peer = spawn_link(fun() -> sasl_failure_peer(Listener, PeerCloses) end),
    Cfg = #{address => "localhost", port => Port, sasl => anon, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {dictionary, Dict} = process_info(Connection, dictionary),
    [Sup | _] = proplists:get_value('$ancestors', Dict),
    Children = supervisor:which_children(Sup),
    {reader, Reader, _, _} = lists:keyfind(reader, 1, Children),
    Pids = [Sup | [Pid || {_, Pid, _, _} <- Children]],
    {links, Links} = process_info(Reader, links),
    [Socket] = [L || L <- Links, is_port(L)],
    MRefs = [monitor(process, Pid) || Pid <- Pids],
    Peer ! go,
    receive
        {amqp10_event, {connection, Connection, {closed, sasl_auth_failure}}} -> ok
    after ?TIMEOUT -> ct:fail(connection_not_closed)
    end,
    [receive
         {'DOWN', MRef, process, _, _} -> ok
     after 5000 -> ct:fail({process_still_alive, [P || P <- Pids, is_process_alive(P)]})
     end || MRef <- MRefs],
    ?assertEqual(undefined, erlang:port_info(Socket)),
    Peer ! stop,
    ok = gen_tcp:close(Listener).

sasl_failure_peer(Listener, PeerCloses) ->
    {ok, Sock} = gen_tcp:accept(Listener),
    receive go -> ok end,
    {ok, <<"AMQP", 3, 1, 0, 0>>} = gen_tcp:recv(Sock, 8),
    Mechs = #'v1_0.sasl_mechanisms'{
               sasl_server_mechanisms = {array, symbol, [{symbol, <<"ANONYMOUS">>}]}},
    Outcome = #'v1_0.sasl_outcome'{code = {ubyte, 1}},
    ok = gen_tcp:send(Sock, <<"AMQP", 3, 1, 0, 0>>),
    ok = gen_tcp:send(Sock, sasl_frame(Mechs)),
    {ok, _SaslInit} = gen_tcp:recv(Sock, 0),
    ok = gen_tcp:send(Sock, sasl_frame(Outcome)),
    case PeerCloses of
        true -> gen_tcp:close(Sock);
        false -> receive stop -> gen_tcp:close(Sock) end
    end.

sasl_frame(Performative) ->
    amqp10_binary_generator:build_frame(
      0, 1, [amqp10_framing:encode_bin(Performative)]).

open_refused(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    %% Reply to the client's open frame with a close frame, i.e. refuse
    %% the connection while the client is still in the open_sent state.
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       Err = #'v1_0.error'{
                                condition = ?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS,
                                description = {utf8, <<"virtual host does not exist">>}},
                       {Ch, [#'v1_0.close'{error = Err}]}
               end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep)],
    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    receive
        {amqp10_event,
         {connection, Connection,
          {closed, {unauthorized_access, <<"virtual host does not exist">>}}}} -> ok
    after 5000 -> exit(close_timeout)
    end.

attach_refused(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                        {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                            next_outgoing_id = {uint, 1},
                                            incoming_window = {uint, 1000},
                                            outgoing_window = {uint, 1000}}
                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{name = Name,
                                             role = false}, <<>>}) ->
                         %% We test only the 1st stage of link refusal:
                         %% Server replies with its local terminus set to null.
                         %% We omit the 2nd stage (the detach frame).
                         {Ch, [#'v1_0.attach'{name = Name,
                                              handle = {uint, 99},
                                              role = true,
                                              target = undefined}]}
                 end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep)],

    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"mock1-sender">>,
                                                    <<"test">>),
    await_link(Sender, attached, attached_timeout),
    Msg = amqp10_msg:new(<<"mock-tag">>, <<"banana">>, true),
    %% We expect that the lib prevents the app from sending messages
    %% in this intermediate link refusal state.
    ?assertEqual({error, attach_refused},
                 amqp10_client:send_msg(Sender, Msg)),

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection).

%% A huge disposition range must settle every outstanding message.
disposition_large_range_settles_outgoing(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{name = Name,
                                             role = false,
                                             target = Target}, <<>>}) ->
                         Attach = #'v1_0.attach'{name = Name,
                                                 handle = {uint, 99},
                                                 role = true,
                                                 target = Target},
                         Flow = #'v1_0.flow'{handle = {uint, 99},
                                             next_incoming_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             next_outgoing_id = {uint, 1},
                                             outgoing_window = {uint, 1000},
                                             link_credit = {uint, 2}},
                         {Ch, {multi, [[Attach], [Flow]]}}
                 end,
    %% Delivery IDs start at 2^32 - 1 and wrap, so the two transfers get 4294967295 and 0.
    Transfer1Step = fun({0 = Ch, #'v1_0.transfer'{handle = {uint, 0}}, _Pay}) ->
                             {Ch, []}
                     end,
    Transfer2Step = fun({0 = Ch, #'v1_0.transfer'{handle = {uint, 0}}, _Pay}) ->
                             Disposition = #'v1_0.disposition'{
                                              role = ?AMQP_ROLE_RECEIVER,
                                              settled = true,
                                              first = {uint, 4294967295},
                                              last = {uint, 2147483645},
                                              state = #'v1_0.accepted'{}},
                             {Ch, [Disposition]}
                     end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep),
             mock_server:amqp_step(Transfer1Step),
             mock_server:amqp_step(Transfer2Step)
            ],
    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"mock1-sender">>,
                                                    <<"test">>),
    await_link(Sender, credited, link_credit_timeout),

    Msg1 = amqp10_msg:new(<<"tag-1">>, <<"one">>, false),
    Msg2 = amqp10_msg:new(<<"tag-2">>, <<"two">>, false),
    ok = amqp10_client:send_msg(Sender, Msg1),
    ok = amqp10_client:send_msg(Sender, Msg2),

    ?assertEqual({accepted, <<"tag-1">>}, await_disposition()),
    ?assertEqual({accepted, <<"tag-2">>}, await_disposition()),

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ok.

%% A peer may grant the largest uint as link credit.
link_credit_max(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{name = Name,
                                             role = false,
                                             target = Target}, <<>>}) ->
                         Attach = #'v1_0.attach'{name = Name,
                                                 handle = {uint, 99},
                                                 role = true,
                                                 target = Target},
                         Flow = #'v1_0.flow'{handle = {uint, 99},
                                             next_incoming_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             next_outgoing_id = {uint, 1},
                                             outgoing_window = {uint, 1000},
                                             link_credit = {uint, 16#ffffffff}},
                         {Ch, {multi, [[Attach], [Flow]]}}
                 end,
    TransferStep = fun({0 = Ch, #'v1_0.transfer'{handle = {uint, 0}}, _Pay}) ->
                           Disposition = #'v1_0.disposition'{
                                            role = ?AMQP_ROLE_RECEIVER,
                                            settled = true,
                                            first = {uint, 4294967295},
                                            state = #'v1_0.accepted'{}},
                           {Ch, [Disposition]}
                   end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep),
             mock_server:amqp_step(TransferStep)
            ],
    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"mock1-sender">>,
                                                    <<"test">>),
    await_link(Sender, credited, link_credit_timeout),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"tag-1">>, <<"one">>, false)),
    ?assertEqual({accepted, <<"tag-1">>}, await_disposition()),

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ok.

%% Drain on a sender link with nothing to send is answered with a FLOW.
drain_with_nothing_available(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    SessionFlow = #'v1_0.flow'{handle = {uint, 99},
                               next_incoming_id = {uint, 1},
                               incoming_window = {uint, 1000},
                               next_outgoing_id = {uint, 1},
                               outgoing_window = {uint, 1000}},
    AttachStep = fun({0 = Ch, #'v1_0.attach'{name = Name,
                                             role = false,
                                             target = Target}, <<>>}) ->
                         Attach = #'v1_0.attach'{name = Name,
                                                 handle = {uint, 99},
                                                 role = true,
                                                 target = Target},
                         Flow = SessionFlow#'v1_0.flow'{link_credit = {uint, 2}},
                         {Ch, {multi, [[Attach], [Flow]]}}
                 end,
    DrainStep = fun({0 = Ch, #'v1_0.transfer'{handle = {uint, 0}}, _Pay}) ->
                        Flow = SessionFlow#'v1_0.flow'{
                                 next_incoming_id = {uint, 2},
                                 delivery_count = {uint, 16#fffffffe},
                                 link_credit = {uint, 1},
                                 drain = true},
                        {Ch, [Flow]}
                end,
    DrainedStep = fun({0 = Ch, #'v1_0.flow'{handle = {uint, 0},
                                            delivery_count = {uint, 16#ffffffff},
                                            link_credit = {uint, 0},
                                            drain = true}, <<>>}) ->
                          Flow = SessionFlow#'v1_0.flow'{
                                   next_incoming_id = {uint, 2},
                                   delivery_count = {uint, 16#ffffffff},
                                   link_credit = {uint, 5}},
                          {Ch, [Flow]}
                  end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep),
             mock_server:amqp_step(DrainStep),
             mock_server:amqp_step(DrainedStep)
            ],
    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"mock1-sender">>,
                                                    <<"test">>),
    await_link(Sender, credited, link_credit_timeout),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"tag-1">>, <<"one">>, true)),
    await_link(Sender, credited, link_credit_timeout),

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ok.

await_disposition() ->
    receive
        {amqp10_disposition, {DeliveryState, DeliveryTag}} ->
            {DeliveryState, DeliveryTag}
    after ?TIMEOUT ->
              ct:fail(missing_disposition)
    end.

multi_transfer_without_delivery_id(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{role = true,
                                             name = Name,
                                             source = Source}, <<>>}) ->
                         {Ch, [#'v1_0.attach'{name = Name,
                                              handle = {uint, 99},
                                              initial_delivery_count = {uint, 1},
                                              source = Source,
                                              role = false}
                              ]}
                 end,

    LinkCreditStep = fun({0 = Ch, #'v1_0.flow'{}, <<>>}) ->
                             {Ch, {multi, [[#'v1_0.transfer'{handle = {uint, 99},
                                                             delivery_id = {uint, 12},
                                                             more = true},
                                            #'v1_0.data'{content = <<"hello ">>}],
                                           [#'v1_0.transfer'{handle = {uint, 99},
                                                             % delivery_id can be omitted
                                                             % for continuation frames
                                                             delivery_id = undefined,
                                                             settled = undefined,
                                                             more = false},
                                            #'v1_0.data'{content = <<"world">>}]
                                          ]}}
                     end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep),
             mock_server:amqp_step(LinkCreditStep)
            ],

    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Receiver} = amqp10_client:attach_receiver_link(Session, <<"mock1-received">>,
                                                    <<"test">>),
    amqp10_client:flow_link_credit(Receiver, 100, 50),
    receive
        {amqp10_msg, Receiver, _InMsg} ->
            ok
    after ?TIMEOUT ->
              exit(delivery_timeout)
    end,

    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection),
    ok.

multi_transfer_max_message_size_exceeded(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{role = true,
                                             name = Name,
                                             source = Source,
                                             max_message_size = {ulong, 20}}, <<>>}) ->
                         {Ch, [#'v1_0.attach'{name = Name,
                                              handle = {uint, 99},
                                              initial_delivery_count = {uint, 1},
                                              source = Source,
                                              role = false}
                              ]}
                 end,
    %% Each data section with a 5 byte content is 10 bytes.
    Frame = fun(DeliveryId, Content, More) ->
                    [#'v1_0.transfer'{handle = {uint, 99},
                                      delivery_id = DeliveryId,
                                      more = More},
                     #'v1_0.data'{content = Content}]
            end,
    LinkCreditStep = fun({0 = Ch, #'v1_0.flow'{}, <<>>}) ->
                             {Ch, {multi, [Frame({uint, 1}, <<"aaaaa">>, true),
                                           Frame(undefined, <<"bbbbb">>, false),
                                           Frame({uint, 2}, <<"ccccc">>, true),
                                           Frame(undefined, <<"ddddd">>, true),
                                           Frame(undefined, <<"eeeee">>, true),
                                           Frame(undefined, <<"fffff">>, false)
                                          ]}}
                     end,
    EndStep = fun({0 = Ch, #'v1_0.end'{error = #'v1_0.error'{
                                                  condition = ?V_1_0_LINK_ERROR_MESSAGE_SIZE_EXCEEDED}},
                   <<>>}) ->
                      {Ch, [#'v1_0.end'{}]}
              end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep),
             mock_server:amqp_step(LinkCreditStep),
             mock_server:amqp_step(EndStep)
            ],
    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Receiver} = amqp10_client:attach_link(
                       Session, #{name => <<"mock1-received">>,
                                  role => {receiver, #{address => <<"test">>,
                                                       durable => none}, self()},
                                  snd_settle_mode => unsettled,
                                  rcv_settle_mode => first,
                                  max_message_size => 20}),
    ok = amqp10_client:flow_link_credit(Receiver, 100, 50),
    receive
        {amqp10_msg, Receiver, Msg} ->
            ?assertEqual([<<"aaaaa">>, <<"bbbbb">>], amqp10_msg:body(Msg))
    after ?TIMEOUT ->
              ct:fail(delivery_timeout)
    end,
    receive
        {amqp10_event,
         {link, Receiver,
          {detached, #'v1_0.error'{condition = ?V_1_0_LINK_ERROR_MESSAGE_SIZE_EXCEEDED}}}} -> ok
    after ?TIMEOUT ->
              flush(),
              ct:fail(detach_timeout)
    end,
    receive
        {amqp10_event, {session, Session, {ended, _}}} -> ok
    after ?TIMEOUT ->
              flush(),
              ct:fail(session_end_timeout)
    end,
    assert_no_message(Receiver),
    ok = amqp10_client:close_connection(Connection).

multi_transfer_aborted(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{role = true,
                                             name = Name,
                                             source = Source}, <<>>}) ->
                         {Ch, [#'v1_0.attach'{name = Name,
                                              handle = {uint, 99},
                                              initial_delivery_count = {uint, 1},
                                              source = Source,
                                              role = false}
                              ]}
                 end,
    Frame = fun(DeliveryId, Content, More) ->
                    [#'v1_0.transfer'{handle = {uint, 99},
                                      delivery_id = DeliveryId,
                                      more = More},
                     #'v1_0.data'{content = Content}]
            end,
    Abort = #'v1_0.transfer'{handle = {uint, 99},
                             settled = true,
                             aborted = true},
    LinkCreditStep = fun({0 = Ch, #'v1_0.flow'{}, <<>>}) ->
                             {Ch, {multi, [Frame({uint, 1}, <<"aaaaa">>, true),
                                           [Abort],
                                           Frame({uint, 2}, <<"bbbbb">>, true),
                                           Frame(undefined, <<"ccccc">>, false),
                                           Frame({uint, 3}, <<"ddddd">>, true),
                                           [Abort#'v1_0.transfer'{more = true},
                                            #'v1_0.data'{content = <<"eeeee">>}]
                                          ]}}
                     end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep),
             mock_server:amqp_step(LinkCreditStep)
            ],
    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Receiver} = amqp10_client:attach_receiver_link(Session, <<"mock1-received">>,
                                                        <<"test">>),
    ok = amqp10_client:flow_link_credit(Receiver, 3, never),
    receive
        {amqp10_msg, Receiver, Msg} ->
            ?assertEqual([<<"bbbbb">>, <<"ccccc">>], amqp10_msg:body(Msg))
    after ?TIMEOUT ->
              ct:fail(delivery_timeout)
    end,
    %% Aborted deliveries use up link credit.
    receive
        {amqp10_event, {link, Receiver, credit_exhausted}} -> ok
    after ?TIMEOUT ->
              flush(),
              ct:fail(credit_exhausted_timeout)
    end,
    assert_no_message(Receiver),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection).

multi_transfer_on_sender_link(Config) ->
    transfer_on_sender_link([#'v1_0.transfer'{handle = {uint, 99},
                                              delivery_id = {uint, 1},
                                              more = true},
                             #'v1_0.data'{content = <<"aaaaa">>}],
                            Config).

aborted_transfer_on_sender_link(Config) ->
    transfer_on_sender_link([#'v1_0.transfer'{handle = {uint, 99},
                                              settled = true,
                                              aborted = true}],
                            Config).

transfer_on_sender_link(Transfer, Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{container_id = {utf8, <<"mock">>}}]}
               end,
    BeginStep = fun({0 = Ch, #'v1_0.begin'{}, _Pay}) ->
                         {Ch, [#'v1_0.begin'{remote_channel = {ushort, Ch},
                                             next_outgoing_id = {uint, 1},
                                             incoming_window = {uint, 1000},
                                             outgoing_window = {uint, 1000}}
                                             ]}
                end,
    AttachStep = fun({0 = Ch, #'v1_0.attach'{name = Name,
                                             role = false,
                                             target = Target}, <<>>}) ->
                         Attach = #'v1_0.attach'{name = Name,
                                                 handle = {uint, 99},
                                                 role = true,
                                                 target = Target},
                         {Ch, {multi, [[Attach], Transfer]}}
                 end,
    EndStep = fun({0 = Ch, #'v1_0.end'{error = #'v1_0.error'{
                                                  condition = ?V_1_0_AMQP_ERROR_NOT_ALLOWED}},
                   <<>>}) ->
                      {Ch, [#'v1_0.end'{}]}
              end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(BeginStep),
             mock_server:amqp_step(AttachStep),
             mock_server:amqp_step(EndStep)
            ],
    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"mock1-sender">>,
                                                    <<"test">>),
    receive
        {amqp10_event,
         {link, Sender,
          {detached, #'v1_0.error'{condition = ?V_1_0_AMQP_ERROR_NOT_ALLOWED}}}} -> ok
    after ?TIMEOUT ->
              flush(),
              ct:fail(detach_timeout)
    end,
    receive
        {amqp10_event, {session, Session, {ended, _}}} -> ok
    after ?TIMEOUT ->
              flush(),
              ct:fail(session_end_timeout)
    end,
    ok = amqp10_client:close_connection(Connection).

frame_size_too_small_rejected(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),

    %% Create a malformed frame where Length (8) is less than DOff * 4 (12)
    MalformedStep = fun(Sock) ->
        ct:pal("Sending malformed frame: Length=8, DOff=3"),
        gen_tcp:send(Sock, <<8:32/unsigned, 3:8/unsigned, 0:8/unsigned, 0:16/unsigned>>)
    end,

    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             MalformedStep],

    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    ok = logger:add_handler(?FUNCTION_NAME, ?MODULE, #{config => self()}),
    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),

    try
        receive
            {amqp10_event, {connection, Connection, {closed, _}}} ->
                ok
        after ?TIMEOUT ->
            exit(frame_size_too_small_assert_failed)
        end,
        receive
            {log, "AMQP 1.0 framing error: frame length (8) is smaller than header size (12)"} ->
                ok
        after ?TIMEOUT ->
            exit(frame_size_too_small_not_logged)
        end
    after
        ok = logger:remove_handler(?FUNCTION_NAME)
    end.

log(#{msg := {Fmt, Args}}, #{config := Pid}) ->
    Pid ! {log, lists:flatten(io_lib:format(Fmt, Args))};
log(_, _) ->
    ok.


max_frame_size_exceeded_rejected(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),

    %% Create a malformed frame where Length (4 GiB) exceeds the 1MB default max_frame_size
    MalformedStep = fun(Sock) ->
        ct:pal("Sending malformed frame: Length=0xFFFFFFFF, DOff=2"),
        gen_tcp:send(Sock, <<16#FFFFFFFF:32/unsigned, 2:8/unsigned, 0:8/unsigned, 0:16/unsigned>>)
    end,

    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             MalformedStep],

    ok = mock_server:set_steps(?config(mock_server, Config), Steps),

    Cfg = #{address => Hostname, port => Port, sasl => none, notify => self()},
    {ok, Connection} = amqp10_client:open_connection(Cfg),

    %% The reader catches the massive frame size and fails
    receive
        {amqp10_event, {connection, Connection, {closed, _}}} ->
            ok
    after ?TIMEOUT ->
        exit(max_frame_size_exceeded_assert_failed)
    end.

outgoing_heartbeat(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    CConf = #{address => Hostname, port => Port,
              idle_time_out => 5000, sasl => ?config(sasl, Config)},
    {ok, Connection} = amqp10_client:open_connection(CConf),
    timer:sleep(35 * 1000), % activemq defaults to 15s I believe
    % check we can still establish a session
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    ok = amqp10_client:end_session(Session),
    ok = amqp10_client:close_connection(Connection).

incoming_heartbeat(Config) ->
    Hostname = ?config(mock_host, Config),
    Port = ?config(mock_port, Config),
    OpenStep = fun({0 = Ch, #'v1_0.open'{}, _Pay}) ->
                       {Ch, [#'v1_0.open'{
                                container_id = {utf8, <<"mock">>},
                                %% The server doesn't expect any heartbeats from us (client).
                                idle_time_out = {uint, 0}}]}
               end,

    CloseStep = fun({0 = Ch, #'v1_0.close'{error = _TODO}, _Pay}) ->
                         {Ch, [#'v1_0.close'{}]}
                end,
    Steps = [fun mock_server:recv_amqp_header_step/1,
             fun mock_server:send_amqp_header_step/1,
             mock_server:amqp_step(OpenStep),
             mock_server:amqp_step(CloseStep)],
    Mock = {_, MockPid} = ?config(mock_server, Config),
    MockRef = monitor(process, MockPid),
    ok = mock_server:set_steps(Mock, Steps),
    CConf = #{address => Hostname, port => Port, sasl => ?config(sasl, Config),
              %% If the server does not send any traffic to us (client), we will expect
              %% our client to close the connection after 1 second because
              %% "the value in idle-time-out SHOULD be half the peer's actual timeout threshold."
              idle_time_out => 500,
              notify => self()},
    {ok, Connection} = amqp10_client:open_connection(CConf),
    %% We expect our client to initiate closing the connection
    %% and the server to reply with a close frame.
    receive
        {amqp10_event,
         {connection, Connection0,
          {closed, _}}}
          when Connection0 =:= Connection ->
            ok
    after ?TIMEOUT ->
              exit(incoming_heartbeat_assert)
    end,
    demonitor(MockRef).

%%% HELPERS
%%%

declare_queue(Config, QName) ->
    case ?config(name, ?config(tc_group_properties, Config)) of
        activemq ->
            ok;
        _ ->
            Q = rabbit_misc:r(<<"/">>, queue, QName),
            {_, _} = rabbit_ct_broker_helpers:rpc(Config, rabbit_amqqueue, declare,
                [Q, true, false, [], none, <<"acting-user">>])
    end,
    queue_address(QName).

%% From rabbitmq_amqp_address.
queue_address(QueueName) ->
    QueueNameQuoted = uri_string:quote(QueueName),
    <<"/queues/", QueueNameQuoted/binary>>.

await_link(Who, What, Err) ->
    receive
        {amqp10_event, {link, Who0, What0}}
          when Who0 =:= Who andalso
               What0 =:= What ->
            ok;
        {amqp10_event, {link, Who0, {detached, Why}}}
          when Who0 =:= Who ->
            ct:fail(Why)
    after ?TIMEOUT ->
              flush(),
              ct:fail(Err)
    end.

publish_messages(Sender, BodyPrefix, Num) ->
    [begin
         Tag = integer_to_binary(T),
         Msg = amqp10_msg:new(Tag, <<BodyPrefix/binary, Tag/binary>>, false),
         ok = amqp10_client:send_msg(Sender, Msg),
         ok = await_disposition(Tag)
     end || T <- lists:seq(1, Num)].

await_disposition(DeliveryTag) ->
    receive
        {amqp10_disposition, {accepted, DeliveryTag0}}
          when DeliveryTag0 =:= DeliveryTag -> ok
    after ?TIMEOUT ->
              flush(),
              ct:fail(dispostion_timeout)
    end.

count_received_messages(Receiver) ->
    count_received_messages0(Receiver, 0).

count_received_messages0(Receiver, Count) ->
    receive
        {amqp10_msg, Receiver, _Msg} ->
            count_received_messages0(Receiver, Count + 1)
    after 5000 ->
              Count
    end.

receive_messages(Receiver, N) ->
    receive_messages0(Receiver, N, []).

receive_messages0(_Receiver, 0, Acc) ->
    lists:reverse(Acc);
receive_messages0(Receiver, N, Acc) ->
    receive
        {amqp10_msg, Receiver, Msg} ->
            receive_messages0(Receiver, N - 1, [Msg | Acc])
    after ?TIMEOUT  ->
              LastReceivedMsg = case Acc of
                                    [] -> none;
                                    [M | _] -> M
                                end,
              ct:fail({timeout,
                       {num_received, length(Acc)},
                       {num_missing, N},
                       {last_received_msg, LastReceivedMsg}
                      })
    end.

assert_no_message(Receiver) ->
    receive {amqp10_msg, Receiver, Msg} -> ct:fail({unexpected_message, Msg})
    after 50 -> ok
    end.

to_bin(X) when is_list(X) ->
    list_to_binary(X).

flush() ->
    receive
        Any ->
            ct:pal("flush ~tp", [Any]),
            flush()
    after 0 ->
              ok
    end.
