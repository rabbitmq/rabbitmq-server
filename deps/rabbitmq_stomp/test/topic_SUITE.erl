%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(topic_SUITE).

-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include("rabbit_stomp.hrl").
-include("rabbit_stomp_frame.hrl").

-define(BINDING_EXCHANGE, <<"perm.test.exchange">>).
-define(BINDING_KEY, <<"private.key">>).
-define(BINDING_USER, <<"stomp-binding-user">>).
-define(BINDING_PASS, <<"stomp-binding-pass">>).
%% Native STOMP subscription queues are named with this prefix.
-define(SUB_QUEUE_PATTERN, <<"^stomp-subscription.*">>).

all() ->
    [{group, list_to_atom("version_" ++ V)} || V <- ?SUPPORTED_VERSIONS].

groups() ->
    Tests = [
        publish_topic_authorisation,
        dead_letter_topic_authorisation,
        dead_letter_routing_key_topic_authorisation,
        subscribe_topic_authorisation,
        publish_topic_authorisation_regex_not_injected,
        subscribe_topic_authorisation_username_with_wildcard_word,
        change_default_topic_exchange,
        subscribe_exchange_authorisation_refused_without_read,
        subscribe_exchange_authorisation_refused_without_write,
        subscribe_exchange_authorisation_allowed
    ],

    [{list_to_atom("version_" ++ V), [sequence], Tests}
     || V <- ?SUPPORTED_VERSIONS].

init_per_suite(Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config,
                                           [{rmq_nodename_suffix, ?MODULE}]),
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config1,
      rabbit_ct_broker_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(Group, Config) ->
    Version = string:sub_string(atom_to_list(Group), 9),
    rabbit_ct_helpers:set_config(Config, [{version, Version}]).

end_per_group(_Group, Config) -> Config.

init_per_testcase(_TestCase, Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, Connection} = amqp_connection:start(#amqp_params_direct{
        node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename)
    }),
    {ok, Channel} = amqp_connection:open_channel(Connection),
    {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {amqp_connection, Connection},
        {amqp_channel, Channel},
        {stomp_client, Client}
      ]),
    init_per_testcase0(Config1).

end_per_testcase(_TestCase, Config) ->
    Connection = ?config(amqp_connection, Config),
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:disconnect(Client),
    #'queue.delete_ok'{} = amqp_channel:call(Channel, #'queue.delete'{queue = <<"dlx.permitted">>}),
    amqp_channel:close(Channel),
    amqp_connection:close(Connection),
    end_per_testcase0(Config).

init_per_testcase0(Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, add_user,
                                 [<<"user">>, <<"pass">>, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_permissions, [
        <<"user">>, <<"/">>, <<".*">>, <<".*">>, <<".*">>, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_topic_permissions, [
        <<"user">>, <<"/">>, <<"amq.topic">>, <<"^{username}.Authorised">>, <<"^{username}.Authorised">>, <<"acting-user">>]),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, ClientFoo} = rabbit_stomp_client:connect(Version, "user", "pass", StompPort),
    rabbit_ct_helpers:set_config(Config, [{client_foo, ClientFoo}]).

end_per_testcase0(Config) ->
    ClientFoo = ?config(client_foo, Config),
    rabbit_stomp_client:disconnect(ClientFoo),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, delete_user,
                                 [<<"user">>, <<"acting-user">>]),
    _ = catch rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, delete_user,
                                           [<<".*">>, <<"acting-user">>]),
    Config.

publish_topic_authorisation(Config) ->
    ClientFoo = ?config(client_foo, Config),

    AuthorisedTopic = <<"/topic/user.AuthorisedTopic">>,
    RestrictedTopic = <<"/topic/user.RestrictedTopic">>,

    %% send on authorised topic
    rabbit_stomp_client:send(
        ClientFoo, 'SUBSCRIBE', [{<<"destination">>, AuthorisedTopic},
                                  {<<"id">>, <<"s0">>},
                                  {<<"durable">>, <<"true">>}]),

    rabbit_stomp_client:send(
        ClientFoo, 'SEND', [{<<"destination">>, AuthorisedTopic}], ["authorised hello"]),

    {ok, _Client1, _, Body} = stomp_receive(ClientFoo, 'MESSAGE'),
    [<<"authorised hello">>] = Body,

    %% send on restricted topic
    rabbit_stomp_client:send(
      ClientFoo, 'SEND', [{<<"destination">>, RestrictedTopic}], ["hello"]),
    {ok, _Client2, Hdrs2, _} = stomp_receive(ClientFoo, 'ERROR'),
    <<"access_refused">> = maps:get(<<"message">>, Hdrs2),
    ok.

dead_letter_topic_authorisation(Config) ->
    ClientFoo = ?config(client_foo, Config),
    DlxHeader = {<<"x-dead-letter-exchange">>, <<"amq.topic">>},

    rabbit_stomp_client:send(
      ClientFoo, 'SEND', [{<<"destination">>, <<"/queue/dlx.permitted">>},
                          {<<"receipt">>, <<"r1">>},
                          DlxHeader,
                          {<<"x-dead-letter-routing-key">>, <<"user.AuthorisedTopic">>}],
      ["hello"]),
    {ok, _, _, _} = stomp_receive(ClientFoo, 'RECEIPT'),

    assert_dead_letter_refused(Config, [DlxHeader]).

dead_letter_routing_key_topic_authorisation(Config) ->
    assert_dead_letter_refused(
      Config, [{<<"x-dead-letter-exchange">>, <<"amq.topic">>},
               {<<"x-dead-letter-routing-key">>, <<"user.RestrictedTopic">>}]).

assert_dead_letter_refused(Config, Headers) ->
    ClientFoo = ?config(client_foo, Config),
    rabbit_stomp_client:send(
      ClientFoo, 'SEND', [{<<"destination">>, <<"/queue/dlx.refused">>} | Headers],
      ["hello"]),
    {ok, _, Hdrs, _} = stomp_receive(ClientFoo, 'ERROR'),
    ?assertEqual(<<"access_refused">>, maps:get(<<"message">>, Hdrs)),
    ?assertEqual({error, not_found},
                 rabbit_ct_broker_helpers:rpc(
                   Config, 0, rabbit_amqqueue, lookup,
                   [rabbit_misc:r(<<"/">>, queue, <<"dlx.refused">>)])).

subscribe_topic_authorisation(Config) ->
    ClientFoo = ?config(client_foo, Config),

    AuthorisedTopic = <<"/topic/user.AuthorisedTopic">>,
    RestrictedTopic = <<"/topic/user.RestrictedTopic">>,

    %% subscribe to authorised topic
    rabbit_stomp_client:send(
        ClientFoo, 'SUBSCRIBE', [{<<"destination">>, AuthorisedTopic},
                                  {<<"id">>, <<"s0">>},
                                  {<<"durable">>, <<"true">>}]),

    rabbit_stomp_client:send(
        ClientFoo, 'SEND', [{<<"destination">>, AuthorisedTopic}], ["authorised hello"]),

    {ok, _Client1, _, Body} = stomp_receive(ClientFoo, 'MESSAGE'),
    [<<"authorised hello">>] = Body,

    %% subscribe to restricted topic
    rabbit_stomp_client:send(
        ClientFoo, 'SUBSCRIBE', [{<<"destination">>, RestrictedTopic},
                                  {<<"id">>, <<"s1">>},
                                  {<<"durable">>, <<"true">>}]),
    {ok, _Client2, Hdrs2, _} = stomp_receive(ClientFoo, 'ERROR'),
    <<"access_refused">> = maps:get(<<"message">>, Hdrs2),
    ok.

publish_topic_authorisation_regex_not_injected(Config) ->
    Username = <<".*">>,
    Password = <<"pass">>,
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, add_user,
                                 [Username, Password, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_permissions, [
        Username, <<"/">>, <<".*">>, <<".*">>, <<".*">>, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_topic_permissions, [
        Username, <<"/">>, <<"amq.topic">>, <<"^{username}\\.Authorised">>, <<".*">>, <<"acting-user">>]),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, ClientRegex} = rabbit_stomp_client:connect(Version, ".*", "pass", StompPort),

    rabbit_stomp_client:send(
        ClientRegex, 'SUBSCRIBE', [{<<"destination">>, <<"/topic/.*.Authorised">>},
                                    {<<"id">>, <<"s0">>},
                                    {<<"durable">>, <<"true">>}]),
    rabbit_stomp_client:send(
        ClientRegex, 'SEND', [{<<"destination">>, <<"/topic/.*.Authorised">>}], ["allowed"]),
    {ok, _Client1, _, Body} = stomp_receive(ClientRegex, 'MESSAGE'),
    [<<"allowed">>] = Body,

    rabbit_stomp_client:send(
        ClientRegex, 'SEND', [{<<"destination">>, <<"/topic/injected.Authorised">>}], ["denied"]),
    {ok, _Client2, Hdrs2, _} = stomp_receive(ClientRegex, 'ERROR'),
    <<"access_refused">> = maps:get(<<"message">>, Hdrs2),

    rabbit_stomp_client:disconnect(ClientRegex),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, delete_user,
                                 [Username, <<"acting-user">>]),
    ok.

subscribe_topic_authorisation_username_with_wildcard_word(Config) ->
    Username = <<".*">>,
    Password = <<"pass">>,
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, add_user,
                                 [Username, Password, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_permissions, [
        Username, <<"/">>, <<".*">>, <<".*">>, <<".*">>, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_topic_permissions, [
        Username, <<"/">>, <<"amq.topic">>, <<".*">>, <<"^{username}\\.Authorised">>, <<"acting-user">>]),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, Client} = rabbit_stomp_client:connect(Version, ".*", "pass", StompPort),
    rabbit_stomp_client:send(
        Client, 'SUBSCRIBE', [{<<"destination">>, <<"/topic/.*.Authorised">>},
                              {<<"id">>, <<"s0">>},
                              {<<"durable">>, <<"true">>}]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    <<"access_refused">> = maps:get(<<"message">>, Hdrs),
    rabbit_stomp_client:disconnect(Client),
    ok.

change_default_topic_exchange(Config) ->
    Channel = ?config(amqp_channel, Config),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Ex = <<"my-topic-exchange">>,
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_stomp, default_topic_exchange, Ex]),
    {ok, ClientFoo} = rabbit_stomp_client:connect(Version, StompPort),
    AuthorisedTopic = <<"/topic/user.AuthorisedTopic">>,

    Declare = #'exchange.declare'{exchange = Ex, type = <<"topic">>},
    #'exchange.declare_ok'{} = amqp_channel:call(Channel, Declare),

    0 = length(rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_binding, list_for_source, [#resource{virtual_host= <<"/">>, kind = exchange, name = Ex}])),

    rabbit_stomp_client:send(
        ClientFoo, 'SUBSCRIBE', [{<<"destination">>, AuthorisedTopic},
                                  {<<"id">>, <<"s0">>},
                                  {<<"durable">>, <<"true">>}]),

    %% STOMP SUBSCRIBE creates the binding asynchronously; wait for it
    %% to be readable (as in consistency).
    ?awaitMatch(1,
                length(rabbit_ct_broker_helpers:rpc(
                         Config, 0, rabbit_binding, list_for_source,
                         [#resource{virtual_host = <<"/">>, kind = exchange, name = Ex}])),
                30_000),

    rabbit_stomp_client:send(
        ClientFoo, 'SEND', [{<<"destination">>, AuthorisedTopic}], ["ohai there"]),

    {ok, _Client1, _, Body} = stomp_receive(ClientFoo, 'MESSAGE'),
    [<<"ohai there">>] = Body,

    Delete = #'exchange.delete'{exchange = Ex},
    #'exchange.delete_ok'{} = amqp_channel:call(Channel, Delete),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, unset_env, [rabbitmq_stomp, default_topic_exchange]),
    rabbit_stomp_client:disconnect(ClientFoo),
    ok.


%% Subscribing to /exchange/<exchange>/<key> creates a binding, so it must be
%% authorised like `queue.bind`.

%% The user can configure, write and read its own subscription queues but has no
%% read on the source exchange.
subscribe_exchange_authorisation_refused_without_read(Config) ->
    binding_authorisation_refused(Config, ?SUB_QUEUE_PATTERN, ?SUB_QUEUE_PATTERN,
                                  ?SUB_QUEUE_PATTERN).

%% The user can read the source exchange but cannot write to its subscription queue.
subscribe_exchange_authorisation_refused_without_write(Config) ->
    binding_authorisation_refused(Config, <<".*">>, <<"^$">>, <<".*">>).

subscribe_exchange_authorisation_allowed(Config) ->
    Channel = ?config(amqp_channel, Config),
    with_binding_user(
      Config, <<".*">>, <<".*">>, <<".*">>,
      fun(Client) ->
              subscribe_to_binding_exchange(Client),
              ?awaitMatch([_], binding_exchange_bindings(Config), 30_000),
              amqp_channel:cast(
                Channel,
                #'basic.publish'{exchange = ?BINDING_EXCHANGE, routing_key = ?BINDING_KEY},
                #amqp_msg{payload = <<"secret-message">>}),
              {ok, _Client1, _Hdrs, Body} = stomp_receive(Client, 'MESSAGE'),
              [<<"secret-message">>] = Body
      end).

binding_authorisation_refused(Config, Configure, Write, Read) ->
    with_binding_user(
      Config, Configure, Write, Read,
      fun(Client) ->
              subscribe_to_binding_exchange(Client),
              {ok, _Client1, Hdrs, _Body} = stomp_receive(Client, 'ERROR'),
              <<"access_refused">> = maps:get(<<"message">>, Hdrs),
              [] = binding_exchange_bindings(Config)
      end).

%% Runs Fun with a STOMP client for a restricted user that has the given
%% configure, write and read permissions, and cleans up afterwards.
with_binding_user(Config, Configure, Write, Read, Fun) ->
    Channel = ?config(amqp_channel, Config),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    #'exchange.declare_ok'{} =
        amqp_channel:call(Channel, #'exchange.declare'{exchange = ?BINDING_EXCHANGE,
                                                       type = <<"direct">>}),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, add_user,
                                 [?BINDING_USER, ?BINDING_PASS, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_permissions,
                                 [?BINDING_USER, <<"/">>, Configure, Write, Read,
                                  <<"acting-user">>]),
    {ok, Client} = rabbit_stomp_client:connect(Version, binary_to_list(?BINDING_USER),
                                               binary_to_list(?BINDING_PASS), StompPort),
    try
        Fun(Client)
    after
        rabbit_stomp_client:disconnect(Client),
        rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, delete_user,
                                     [?BINDING_USER, <<"acting-user">>]),
        amqp_channel:call(Channel, #'exchange.delete'{exchange = ?BINDING_EXCHANGE})
    end.

subscribe_to_binding_exchange(Client) ->
    Destination = <<"/exchange/", ?BINDING_EXCHANGE/binary, "/", ?BINDING_KEY/binary>>,
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, Destination},
                            {<<"id">>, <<"binding-sub">>}]).

binding_exchange_bindings(Config) ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0, rabbit_binding, list_for_source,
      [#resource{virtual_host = <<"/">>, kind = exchange, name = ?BINDING_EXCHANGE}]).

stomp_receive(Client, Command) ->
    {#stomp_frame{command     = Command,
        headers     = Hdrs,
        body_iolist_rev = Body},   Client1} =
        rabbit_stomp_client:recv(Client),
    {ok, Client1, Hdrs, Body}.
