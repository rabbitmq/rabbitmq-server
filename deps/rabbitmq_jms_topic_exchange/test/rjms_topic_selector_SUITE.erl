%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rjms_topic_selector_SUITE).

-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include("rabbit_jms_topic_exchange.hrl").

-import(rabbit_ct_client_helpers, [open_connection_and_channel/1,
                                   close_connection_and_channel/2]).

%% Useful test constructors
-define(BSELECTARG(BinStr), {?RJMS_COMPILED_SELECTOR_ARG, longstr, BinStr}).
-define(BASICMSG(Payload, Hdrs), #'amqp_msg'{props=#'P_basic'{headers=Hdrs}, payload=Payload}).

all() ->
    [
      {group, tests}
    ].

groups() ->
    [
     {tests, [], [
                  test_topic_selection,
                  same_key_and_queue_different_selectors,
                  binding_stored_under_legacy_key,
                  restart_with_auto_delete_topic_exchange
                 ]}
    ].

%% -------------------------------------------------------------------
%% Test suite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config, [
                                                    {rmq_nodename_suffix, Group}
                                                   ]),
    rabbit_ct_helpers:run_setup_steps(Config1,
                                      rabbit_ct_broker_helpers:setup_steps() ++
                                          rabbit_ct_client_helpers:setup_steps()).

end_per_group(_, Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
                                         rabbit_ct_client_helpers:teardown_steps() ++
                                             rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Test cases.
%% -------------------------------------------------------------------

test_topic_selection(Config) ->
    {Connection, Channel} = open_connection_and_channel(Config),
    #'confirm.select_ok'{} = amqp_channel:call(Channel, #'confirm.select'{}),

    Exchange = declare_rjms_exchange(Channel, "rjms_test_topic_selector_exchange", false, false, []),

    %% Declare a queue and bind it
    Q = declare_queue(Channel),
    bind_queue(Channel, Q, Exchange, <<"select-key">>, [?BSELECTARG(<<"{ident, <<\"boolVal\">>}.">>)]),

    publish_two_messages(Channel, Exchange, <<"select-key">>),
    amqp_channel:wait_for_confirms(Channel, 5),

    get_and_check(Channel, Q, 0, <<"true">>),

    amqp_channel:call(Channel, #'exchange.delete'{exchange = Exchange}),
    close_connection_and_channel(Connection, Channel),
    ok.

same_key_and_queue_different_selectors(Config) ->
    {Connection, Channel} = open_connection_and_channel(Config),
    #'confirm.select_ok'{} = amqp_channel:call(Channel, #'confirm.select'{}),

    Exchange = declare_rjms_exchange(Channel, "rjms_same_key_selectors_exchange", false, false, []),
    Q = declare_queue(Channel),
    TrueSelector = [?BSELECTARG(<<"{ident, <<\"boolVal\">>}.">>)],
    FalseSelector = [?BSELECTARG(<<"{'not', {ident, <<\"boolVal\">>}}.">>)],
    bind_queue(Channel, Q, Exchange, <<"select-key">>, TrueSelector),
    bind_queue(Channel, Q, Exchange, <<"select-key">>, FalseSelector),

    publish_two_messages(Channel, Exchange, <<"select-key">>),
    amqp_channel:wait_for_confirms(Channel, 5),
    ?assertEqual(2, message_count(Channel, Q)),
    drain(Channel, Q),

    unbind_queue(Channel, Q, Exchange, <<"select-key">>, FalseSelector),
    publish_two_messages(Channel, Exchange, <<"select-key">>),
    amqp_channel:wait_for_confirms(Channel, 5),
    get_and_check(Channel, Q, 0, <<"true">>),

    amqp_channel:call(Channel, #'exchange.delete'{exchange = Exchange}),
    close_connection_and_channel(Connection, Channel),
    ok.

binding_stored_under_legacy_key(Config) ->
    {Connection, Channel} = open_connection_and_channel(Config),
    #'confirm.select_ok'{} = amqp_channel:call(Channel, #'confirm.select'{}),

    Exchange = declare_rjms_exchange(Channel, "rjms_legacy_key_exchange", false, false, []),
    Q = declare_queue(Channel),
    Selector = [?BSELECTARG(<<"{ident, <<\"boolVal\">>}.">>)],
    bind_queue(Channel, Q, Exchange, <<"select-key">>, Selector),

    XName = rabbit_misc:r(<<"/">>, exchange, Exchange),
    QName = rabbit_misc:r(<<"/">>, queue, Q),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, store_under_legacy_key,
                                      [XName, <<"select-key">>, QName]),

    publish_two_messages(Channel, Exchange, <<"select-key">>),
    amqp_channel:wait_for_confirms(Channel, 5),
    get_and_check(Channel, Q, 0, <<"true">>),

    unbind_queue(Channel, Q, Exchange, <<"select-key">>, Selector),
    ?assertEqual(0, dict:size(rabbit_ct_broker_helpers:rpc(
                                Config, 0, rabbit_db_jms_exchange, get, [XName]))),

    amqp_channel:call(Channel, #'exchange.delete'{exchange = Exchange}),
    close_connection_and_channel(Connection, Channel),
    ok.

store_under_legacy_key(XName, Key, Dest) ->
    Funs = rabbit_db_jms_exchange:get(XName),
    [{{Key, Dest, _Args}, Fun}] = dict:to_list(Funs),
    rabbit_db_jms_exchange:insert(XName, dict:from_list([{{Key, Dest}, Fun}])).

restart_with_auto_delete_topic_exchange(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    {_Connection, Channel} = open_connection_and_channel(Config),
    #'confirm.select_ok'{} = amqp_channel:call(Channel, #'confirm.select'{}),

    Exchange = declare_rjms_exchange(Channel, "restart_with_auto_delete_topic_exchange", true, true, []),
    %% Declare a queue and bind it
    %% Q = declare_queue(Channel),
    #'queue.declare_ok'{queue = Q} = amqp_channel:call(Channel, #'queue.declare'{durable = true}),
    bind_queue(Channel, Q, Exchange, <<"select-key">>, [?BSELECTARG(<<"{ident, <<\"boolVal\">>}.">>)]),
    ok = rabbit_control_helper:command(stop_app, Server),
    ok = rabbit_control_helper:command(start_app, Server).

%% -------------------------------------------------------------------
%% Helpers.
%% -------------------------------------------------------------------

%% Declare a rjms_topic_selector exchange, with args
declare_rjms_exchange(Ch, XNameStr, Durable, AutoDelete, XArgs) ->
    Exchange = list_to_binary(XNameStr),
    Decl = #'exchange.declare'{ exchange = Exchange
                              , type = <<"x-jms-topic">>
                              , durable = Durable
                              , auto_delete = AutoDelete
                              , arguments = XArgs },
    #'exchange.declare_ok'{} = amqp_channel:call(Ch, Decl),
    Exchange.

%% Bind a selector queue to an exchange
bind_queue(Ch, Q, Ex, RKey, Args) ->
    Binding = #'queue.bind'{ queue       = Q
                           , exchange    = Ex
                           , routing_key = RKey
                           , arguments   = Args
                           },
    #'queue.bind_ok'{} = amqp_channel:call(Ch, Binding),
    ok.

unbind_queue(Ch, Q, Ex, RKey, Args) ->
    Unbinding = #'queue.unbind'{ queue       = Q
                               , exchange    = Ex
                               , routing_key = RKey
                               , arguments   = Args
                               },
    #'queue.unbind_ok'{} = amqp_channel:call(Ch, Unbinding),
    ok.

message_count(Ch, Q) ->
    #'queue.declare_ok'{message_count = N} =
        amqp_channel:call(Ch, #'queue.declare'{queue = Q, passive = true}),
    N.

drain(Ch, Q) ->
    case amqp_channel:call(Ch, #'basic.get'{queue = Q, no_ack = true}) of
        {#'basic.get_ok'{}, _} -> drain(Ch, Q);
        #'basic.get_empty'{}   -> ok
    end.

%% Declare a queue, return Q name (as binary)
declare_queue(Ch) ->
    #'queue.declare_ok'{queue = Q} = amqp_channel:call(Ch, #'queue.declare'{durable = true}),
    Q.

%% Get message from Q and check remaining and payload.
get_and_check(Channel, Queue, ExpectedRemaining, ExpectedPayload) ->
    Get = #'basic.get'{queue = Queue},
    {#'basic.get_ok'{delivery_tag = Tag, message_count = Remaining}, Content}
      = amqp_channel:call(Channel, Get),
    amqp_channel:cast(Channel, #'basic.ack'{delivery_tag = Tag}),

    ExpectedRemaining = Remaining,
    ExpectedPayload = Content#amqp_msg.payload,
    ok.

publish_two_messages(Chan, Exch, RoutingKey) ->
    Publish = #'basic.publish'{exchange = Exch, routing_key = RoutingKey},
    amqp_channel:cast(Chan, Publish, ?BASICMSG(<<"false">>, [{<<"boolVal">>, 'bool', false}])),
    amqp_channel:cast(Chan, Publish, ?BASICMSG(<<"true">>, [{<<"boolVal">>, 'bool', true}])),
    ok.
