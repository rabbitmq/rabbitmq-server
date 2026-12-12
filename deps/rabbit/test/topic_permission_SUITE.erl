%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(topic_permission_SUITE).

-include_lib("proper/include/proper.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp10_common/include/amqp10_framing.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").

-compile([export_all, nowarn_export_all]).

-define(FORWARDING_QUEUE, <<"orders-dead-letters">>).
-define(FORWARDING_EXCHANGE, <<"orders-forwarding">>).
-define(FORWARDING_SOURCE, <<"orders-relay">>).

all() ->
    [
     {group, sequential_tests}
    ].

groups() ->
    [
     {sequential_tests, [],
      [
       amqp_x_cc_annotation,
       amqpl_cc_headers,
       amqpl_bcc_headers,
       dead_letter_routing_key_refused,
       dead_letter_routing_key_permitted,
       dead_letter_routing_key_missing_exchange,
       dead_letter_routing_key_direct_exchange,
       dead_letter_routing_key_no_topic_permissions,
       forward_dead_letter_refused,
       forward_dead_letter_permitted,
       forward_dead_letter_no_topic_permissions,
       forward_alternate_exchange_refused,
       forward_alternate_exchange_permitted,
       forward_alternate_exchange_no_topic_permissions,
       forward_exchange_binding_refused,
       forward_exchange_binding_permitted,
       forward_exchange_binding_no_topic_permissions,
       forward_single_word_pattern_refused,
       forward_multi_word_pattern_refused,
       forward_redeclare_not_rechecked,
       forward_exchange_binding_new_key_refused,
       topic_permission_database_access,
       topic_permission_checks,
       topic_permission_projection,
       topic_permission_khepri_error_fails_closed,
       topic_permission_khepri_error_fails_closed_prop
      ]}
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(amqp10_client),
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:set_config(
                Config,
                [{rmq_nodename_suffix, ?MODULE}]),
    rabbit_ct_helpers:run_setup_steps(
      Config1,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(
      Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    case atom_to_list(Testcase) of
        "forward_" ++ _ ->
            ok = clear_topic_permissions(Config),
            Ch = rabbit_ct_client_helpers:open_channel(Config),
            delete_forwarding(Ch),
            ok = rabbit_ct_client_helpers:close_channel(Ch);
        _ ->
            ok
    end,
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

amqp_x_cc_annotation(Config) ->
    ok = set_topic_permissions(Config, "^a", ".*"),

    QName1 = <<"queue 1">>,
    QName2 = <<"queue 2">>,
    {Connection, Session1, LinkPair} = amqp_utils:init(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(LinkPair, QName1, #{}),
    {ok, _} = rabbitmq_amqp_client:declare_queue(LinkPair, QName2, #{}),
    ok = rabbitmq_amqp_client:bind_queue(LinkPair, QName1, <<"amq.topic">>, <<"a.1">>, #{}),
    ok = rabbitmq_amqp_client:bind_queue(LinkPair, QName2, <<"amq.topic">>, <<"a.2">>, #{}),

    {ok, Sender1} = amqp10_client:attach_sender_link(
                      Session1,
                      <<"sender 1">>,
                      rabbitmq_amqp_address:exchange(<<"amq.topic">>, <<"a.1">>)),
    ok = amqp_utils:wait_for_credit(Sender1),
    {ok, Receiver1} = amqp10_client:attach_receiver_link(
                        Session1, <<"receiver 1">>, rabbitmq_amqp_address:queue(QName1), settled),
    {ok, Receiver2} = amqp10_client:attach_receiver_link(
                        Session1, <<"receiver 2">>, rabbitmq_amqp_address:queue(QName2), settled),
    %% We have permissions to send to both topics.
    %% Therefore, m1 should be sent to both queues.
    ok = amqp10_client:send_msg(Sender1, amqp10_msg:set_message_annotations(
                                           #{<<"x-cc">> => {list, [{utf8, <<"a.2">>}]}},
                                           amqp10_msg:new(<<"t1">>, <<"m1">>, true))),
    {ok, Msg1} = amqp10_client:get_msg(Receiver1),
    {ok, Msg2} = amqp10_client:get_msg(Receiver2),
    ?assertEqual([<<"m1">>], amqp10_msg:body(Msg1)),
    ?assertEqual([<<"m1">>], amqp10_msg:body(Msg2)),
    ok = amqp_utils:detach_link_sync(Sender1),
    ok = amqp_utils:detach_link_sync(Receiver1),
    ok = amqp_utils:detach_link_sync(Receiver2),

    {ok, Session2} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender2} = amqp10_client:attach_sender_link(
                      Session2,
                      <<"sender 2">>,
                      rabbitmq_amqp_address:exchange(<<"amq.topic">>, <<"x.1">>)),
    ok = amqp_utils:wait_for_credit(Sender2),
    ok = amqp10_client:send_msg(Sender2, amqp10_msg:set_message_annotations(
                                           #{<<"x-cc">> => {list, [{utf8, <<"a.2">>}]}},
                                           amqp10_msg:new(<<"t2">>, <<"m2">>, true))),
    receive
        {amqp10_event,
         {session, Session2,
          {ended,
           #'v1_0.error'{
              condition = ?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS,
              description = {utf8, Description1}}}}} ->
            ?assertEqual(
               <<"write access to topic 'x.1' in exchange 'amq.topic' in vhost '/' refused for user 'guest'">>,
               Description1)
    after 30_000 -> amqp_utils:flush(missing_ended),
                  ct:fail({missing_event, ?LINE})
    end,

    {ok, Session3} = amqp10_client:begin_session_sync(Connection),
    {ok, Sender3} = amqp10_client:attach_sender_link(
                      Session3,
                      <<"sender 3">>,
                      rabbitmq_amqp_address:exchange(<<"amq.topic">>, <<"a.1">>)),
    ok = amqp_utils:wait_for_credit(Sender3),
    ok = amqp10_client:send_msg(Sender3, amqp10_msg:set_message_annotations(
                                           #{<<"x-cc">> => {list, [{utf8, <<"x.2">>}]}},
                                           amqp10_msg:new(<<"t3">>, <<"m3">>, true))),
    receive
        {amqp10_event,
         {session, Session3,
          {ended,
           #'v1_0.error'{
              condition = ?V_1_0_AMQP_ERROR_UNAUTHORIZED_ACCESS,
              description = {utf8, Description2}}}}} ->
            ?assertEqual(
               <<"write access to topic 'x.2' in exchange 'amq.topic' in vhost '/' refused for user 'guest'">>,
               Description2)
    after 30_000 -> amqp_utils:flush(missing_ended),
                  ct:fail({missing_event, ?LINE})
    end,

    {ok, #{message_count := 0}} = rabbitmq_amqp_client:delete_queue(LinkPair, QName1),
    {ok, #{message_count := 0}} = rabbitmq_amqp_client:delete_queue(LinkPair, QName2),
    ok = amqp_utils:end_session_sync(Session1),
    ok = amqp10_client:close_connection(Connection),
    ok = clear_topic_permissions(Config).

amqpl_cc_headers(Config) ->
    amqpl_headers(<<"CC">>, Config).

amqpl_bcc_headers(Config) ->
    amqpl_headers(<<"BCC">>, Config).

amqpl_headers(Header, Config) ->
    QName1 = <<"q1">>,
    QName2 = <<"q2">>,
    Ch1 = rabbit_ct_client_helpers:open_channel(Config),

    ok = set_topic_permissions(Config, "^a", ".*"),

    #'queue.declare_ok'{} = amqp_channel:call(Ch1, #'queue.declare'{queue = QName1, durable = true}),
    #'queue.declare_ok'{} = amqp_channel:call(Ch1, #'queue.declare'{queue = QName2, durable = true}),
    #'queue.bind_ok'{} = amqp_channel:call(Ch1, #'queue.bind'{queue = QName1,
                                                              exchange = <<"amq.topic">>,
                                                              routing_key = <<"a.1">>}),
    #'queue.bind_ok'{} = amqp_channel:call(Ch1, #'queue.bind'{queue = QName2,
                                                              exchange = <<"amq.topic">>,
                                                              routing_key = <<"a.2">>}),

    amqp_channel:call(Ch1, #'confirm.select'{}),
    amqp_channel:register_confirm_handler(Ch1, self()),

    %% We have permissions to send to both topics.
    %% Therefore, m1 should be sent to both queues.
    amqp_channel:call(
      Ch1,
      #'basic.publish'{exchange = <<"amq.topic">>,
                       routing_key = <<"a.1">>},
      #amqp_msg{payload = <<"m1">>,
                props = #'P_basic'{headers = [{Header, array, [{longstr, <<"a.2">>}]}]}}),
    receive #'basic.ack'{} -> ok
    after 30_000 -> ct:fail({missing_confirm, ?LINE})
    end,

    monitor(process, Ch1),
    amqp_channel:call(
      Ch1,
      #'basic.publish'{exchange = <<"amq.topic">>,
                       routing_key = <<"x.1">>},
      #amqp_msg{payload = <<"m2">>,
                props = #'P_basic'{headers = [{Header, array, [{longstr, <<"a.2">>}]}]}}),
    ok = assert_channel_down(
           Ch1,
           <<"ACCESS_REFUSED - write access to topic 'x.1' in exchange "
             "'amq.topic' in vhost '/' refused for user 'guest'">>),

    Ch2 = rabbit_ct_client_helpers:open_channel(Config),
    monitor(process, Ch2),
    amqp_channel:call(
      Ch2,
      #'basic.publish'{exchange = <<"amq.topic">>,
                       routing_key = <<"a.1">>},
      #amqp_msg{payload = <<"m3">>,
                props = #'P_basic'{headers = [{Header, array, [{longstr, <<"x.2">>}]}]}}),
    ok = assert_channel_down(
           Ch2,
           <<"ACCESS_REFUSED - write access to topic 'x.2' in exchange "
             "'amq.topic' in vhost '/' refused for user 'guest'">>),

    Ch3 = rabbit_ct_client_helpers:open_channel(Config),
    ?assertEqual(#'queue.delete_ok'{message_count = 1},
                 amqp_channel:call(Ch3, #'queue.delete'{queue = QName1})),
    ?assertEqual(#'queue.delete_ok'{message_count = 1},
                 amqp_channel:call(Ch3, #'queue.delete'{queue = QName2})),
    ok = rabbit_ct_client_helpers:close_channel(Ch3),
    ok = clear_topic_permissions(Config).

dead_letter_routing_key_refused(Config) ->
    ok = set_topic_permissions(Config, "^public\\..*$", ".*"),
    QName = <<"orders-dead-letters">>,
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    monitor(process, Ch),
    catch amqp_channel:call(
            Ch, #'queue.declare'{queue = QName,
                                 durable = true,
                                 arguments = dead_letter_args(<<"amq.topic">>,
                                                              <<"admin.secret">>)}),
    ok = assert_channel_down(
           Ch,
           <<"ACCESS_REFUSED - write access to topic 'admin.secret' in exchange "
             "'amq.topic' in vhost '/' refused for user 'guest'">>),

    Ch2 = rabbit_ct_client_helpers:open_channel(Config),
    ?assertEqual(#'queue.delete_ok'{message_count = 0},
                 amqp_channel:call(Ch2, #'queue.delete'{queue = QName})),
    ok = rabbit_ct_client_helpers:close_channel(Ch2),
    ok = clear_topic_permissions(Config).

dead_letter_routing_key_permitted(Config) ->
    ok = set_topic_permissions(Config, "^public\\..*$", ".*"),
    QName = <<"orders-dead-letters">>,
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    #'queue.declare_ok'{} = amqp_channel:call(
                              Ch, #'queue.declare'{queue = QName,
                                                   durable = true,
                                                   arguments = dead_letter_args(
                                                                 <<"amq.topic">>,
                                                                 <<"public.orders">>)}),
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = QName}),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    ok = clear_topic_permissions(Config).

dead_letter_routing_key_missing_exchange(Config) ->
    ok = set_topic_permissions(Config, "^public\\..*$", ".*"),
    QName = <<"orders-dead-letters">>,
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    #'queue.declare_ok'{} = amqp_channel:call(
                              Ch, #'queue.declare'{queue = QName,
                                                   durable = true,
                                                   arguments = dead_letter_args(
                                                                 <<"no-such-exchange">>,
                                                                 <<"admin.secret">>)}),
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = QName}),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    ok = clear_topic_permissions(Config).

dead_letter_routing_key_direct_exchange(Config) ->
    ok = set_topic_permissions(Config, "^public\\..*$", ".*"),
    QName = <<"orders-dead-letters">>,
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    #'queue.declare_ok'{} = amqp_channel:call(
                              Ch, #'queue.declare'{queue = QName,
                                                   durable = true,
                                                   arguments = dead_letter_args(
                                                                 <<"amq.direct">>,
                                                                 <<"admin.secret">>)}),
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = QName}),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    ok = clear_topic_permissions(Config).

dead_letter_routing_key_no_topic_permissions(Config) ->
    QName = <<"orders-dead-letters">>,
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    #'queue.declare_ok'{} = amqp_channel:call(
                              Ch, #'queue.declare'{queue = QName,
                                                   durable = true,
                                                   arguments = dead_letter_args(
                                                                 <<"amq.topic">>,
                                                                 <<"admin.secret">>)}),
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = QName}),
    ok = rabbit_ct_client_helpers:close_channel(Ch).

forward_dead_letter_refused(Config) ->
    forward_refused(Config, dead_letter).

forward_dead_letter_permitted(Config) ->
    forward_permitted(Config, dead_letter, ".*").

forward_dead_letter_no_topic_permissions(Config) ->
    forward_permitted(Config, dead_letter, undefined).

forward_alternate_exchange_refused(Config) ->
    forward_refused(Config, alternate_exchange).

forward_alternate_exchange_permitted(Config) ->
    forward_permitted(Config, alternate_exchange, ".*").

forward_alternate_exchange_no_topic_permissions(Config) ->
    forward_permitted(Config, alternate_exchange, undefined).

forward_exchange_binding_refused(Config) ->
    forward_refused(Config, exchange_binding).

forward_exchange_binding_permitted(Config) ->
    forward_permitted(Config, exchange_binding, ".*").

forward_exchange_binding_no_topic_permissions(Config) ->
    forward_permitted(Config, exchange_binding, undefined).

forward_single_word_pattern_refused(Config) ->
    forward_refused(Config, exchange_binding, "^[^.]+$", <<"#.#">>).

forward_multi_word_pattern_refused(Config) ->
    forward_refused(Config, exchange_binding, ".*\\..*", <<"#">>).

forward_redeclare_not_rechecked(Config) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    Routes = [dead_letter, alternate_exchange, exchange_binding],
    [declare_forwarding(Ch, Route) || Route <- Routes],
    ok = set_topic_permissions(Config, "^public\\..*$", ".*"),
    [declare_forwarding(Ch, Route) || Route <- Routes],
    ok = rabbit_ct_client_helpers:close_channel(Ch).

forward_exchange_binding_new_key_refused(Config) ->
    Ch1 = rabbit_ct_client_helpers:open_channel(Config),
    declare_forwarding(Ch1, exchange_binding),
    ok = rabbit_ct_client_helpers:close_channel(Ch1),
    ok = set_topic_permissions(Config, "^public\\..*$", ".*"),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config),
    ?assertExit({{shutdown, {server_initiated_close, 403, _}}, _},
                amqp_channel:call(Ch2, #'exchange.bind'{source = ?FORWARDING_SOURCE,
                                                        destination = <<"amq.topic">>,
                                                        routing_key = <<"public.orders">>})).

forward_refused(Config, Route) ->
    forward_refused(Config, Route, "^public\\..*$", <<"#">>).

forward_refused(Config, Route, WritePat, Topic) ->
    ok = set_topic_permissions(Config, WritePat, ".*"),
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    Reason = <<"ACCESS_REFUSED - write access to topic '", Topic/binary,
               "' in exchange 'amq.topic' in vhost '/' refused for user 'guest'">>,
    ?assertExit({{shutdown, {server_initiated_close, 403, Reason}}, _},
                declare_forwarding(Ch, Route)),
    assert_not_forwarding(Config, Route).

forward_permitted(Config, Route, undefined) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    declare_forwarding(Ch, Route),
    ok = rabbit_ct_client_helpers:close_channel(Ch);
forward_permitted(Config, Route, WritePat) ->
    ok = set_topic_permissions(Config, WritePat, ".*"),
    forward_permitted(Config, Route, undefined).

assert_not_forwarding(Config, dead_letter) ->
    assert_not_found(Config, #'queue.declare'{queue = ?FORWARDING_QUEUE,
                                              passive = true});
assert_not_forwarding(Config, alternate_exchange) ->
    assert_not_found(Config, #'exchange.declare'{exchange = ?FORWARDING_EXCHANGE,
                                                 passive = true});
assert_not_forwarding(Config, exchange_binding) ->
    ?assertEqual([], rabbit_ct_broker_helpers:rpc(
                       Config, 0, rabbit_binding, list_for_source_and_destination,
                       [rabbit_misc:r(<<"/">>, exchange, ?FORWARDING_SOURCE),
                        rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>)])).

assert_not_found(Config, PassiveDeclare) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    ?assertExit({{shutdown, {server_initiated_close, 404, _}}, _},
                amqp_channel:call(Ch, PassiveDeclare)).

declare_forwarding(Ch, dead_letter) ->
    #'queue.declare_ok'{} = amqp_channel:call(
                              Ch, #'queue.declare'{queue = ?FORWARDING_QUEUE,
                                                   durable = true,
                                                   arguments = [{<<"x-dead-letter-exchange">>,
                                                                 longstr, <<"amq.topic">>}]});
declare_forwarding(Ch, alternate_exchange) ->
    #'exchange.declare_ok'{} = amqp_channel:call(
                                 Ch, #'exchange.declare'{exchange = ?FORWARDING_EXCHANGE,
                                                         type = <<"fanout">>,
                                                         arguments = [{<<"alternate-exchange">>,
                                                                       longstr, <<"amq.topic">>}]});
declare_forwarding(Ch, exchange_binding) ->
    #'exchange.declare_ok'{} = amqp_channel:call(
                                 Ch, #'exchange.declare'{exchange = ?FORWARDING_SOURCE,
                                                         type = <<"fanout">>}),
    #'exchange.bind_ok'{} = amqp_channel:call(
                              Ch, #'exchange.bind'{source = ?FORWARDING_SOURCE,
                                                   destination = <<"amq.topic">>,
                                                   routing_key = <<>>}).

delete_forwarding(Ch) ->
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = ?FORWARDING_QUEUE}),
    [#'exchange.delete_ok'{} = amqp_channel:call(Ch, #'exchange.delete'{exchange = X})
     || X <- [?FORWARDING_EXCHANGE, ?FORWARDING_SOURCE]],
    ok.

dead_letter_args(DLX, RoutingKey) ->
    [{<<"x-dead-letter-exchange">>, longstr, DLX},
     {<<"x-dead-letter-routing-key">>, longstr, RoutingKey},
     {<<"x-message-ttl">>, long, 0}].

topic_permission_database_access(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, ?MODULE, clear_tables, []),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
        ?MODULE, topic_permission_database_access1, [Config]).

topic_permission_database_access1(_Config) ->
    rabbit_vhost:add(<<"/">>, <<"acting-user">>),
    rabbit_vhost:add(<<"other-vhost">>, <<"acting-user">>),
    rabbit_auth_backend_internal:add_user(<<"guest">>, <<"guest">>, <<"acting-user">>),
    rabbit_auth_backend_internal:add_user(<<"dummy">>, <<"dummy">>, <<"acting-user">>),

    ok = rabbit_auth_backend_internal:set_topic_permissions(
           <<"guest">>, <<"/">>, <<"amq.topic">>, "^a", "^a", <<"acting-user">>
          ),
    1 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),
    0 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"dummy">>)),
    1 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"/">>)),
    0 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"other-vhost">>)),
    1 = length(rabbit_auth_backend_internal:list_user_vhost_topic_permissions(<<"guest">>,<<"/">>)),
    0 = length(rabbit_auth_backend_internal:list_user_vhost_topic_permissions(<<"guest">>,<<"other-vhost">>)),
    1 = length(rabbit_auth_backend_internal:list_topic_permissions()),

    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"other-vhost">>, <<"amq.topic">>, ".*", ".*", <<"acting-user">>
    ),
    2 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),
    0 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"dummy">>)),
    1 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"/">>)),
    1 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"other-vhost">>)),
    1 = length(rabbit_auth_backend_internal:list_user_vhost_topic_permissions(<<"guest">>,<<"/">>)),
    1 = length(rabbit_auth_backend_internal:list_user_vhost_topic_permissions(<<"guest">>,<<"other-vhost">>)),
    2 = length(rabbit_auth_backend_internal:list_topic_permissions()),

    %% `set_topic_permissions' rejects unknown exchanges, so declare the two
    %% extras here as topic exchanges before referencing them.
    [rabbit_exchange:declare(
       rabbit_misc:r(<<"/">>, exchange, X), topic, true, false, false, [],
       <<"acting-user">>) || X <- [<<"topic1">>, <<"topic2">>]],

    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"/">>, <<"topic1">>, "^a", "^a", <<"acting-user">>
    ),
    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"/">>, <<"topic2">>, "^a", "^a", <<"acting-user">>
    ),

    4 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),
    3 = length(rabbit_auth_backend_internal:list_user_vhost_topic_permissions(<<"guest">>,<<"/">>)),
    1 = length(rabbit_auth_backend_internal:list_user_vhost_topic_permissions(<<"guest">>,<<"other-vhost">>)),
    4 = length(rabbit_auth_backend_internal:list_topic_permissions()),

    rabbit_auth_backend_internal:clear_topic_permissions(<<"guest">>, <<"other-vhost">>,
                                                         <<"acting-user">>),
    0 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"other-vhost">>)),
    3 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),
    rabbit_auth_backend_internal:clear_topic_permissions(<<"guest">>, <<"/">>, <<"topic1">>,
                                                         <<"acting-user">>),
    2 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),
    rabbit_auth_backend_internal:clear_topic_permissions(<<"guest">>, <<"/">>,
                                                         <<"acting-user">>),
    0 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),


    {error, {no_such_user, _}} = (catch rabbit_auth_backend_internal:set_topic_permissions(
        <<"non-existing-user">>, <<"other-vhost">>, <<"amq.topic">>, ".*", ".*", <<"acting-user">>
    )),

    {error, {no_such_vhost, _}} = (catch rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"non-existing-vhost">>, <<"amq.topic">>, ".*", ".*", <<"acting-user">>
    )),

    {error, {no_such_user, _}} = (catch rabbit_auth_backend_internal:set_topic_permissions(
        <<"non-existing-user">>, <<"non-existing-vhost">>, <<"amq.topic">>, ".*", ".*", <<"acting-user">>
    )),

    {error, {no_such_exchange, _}} = (catch rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"/">>, <<"non-existing-exchange">>, ".*", ".*", <<"acting-user">>
    )),

    {error, {no_such_user, _}} = (catch rabbit_auth_backend_internal:list_user_topic_permissions(
        <<"non-existing-user">>
    )),

    {error, {no_such_vhost, _}} = (catch rabbit_auth_backend_internal:list_vhost_topic_permissions(
        <<"non-existing-vhost">>
    )),

    {error, {invalid_regexp, _, _}} = (catch rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"/">>, <<"amq.topic">>, "[", "^a", <<"acting-user">>
    )),

    [rabbit_exchange:delete(
       rabbit_misc:r(<<"/">>, exchange, X), false, <<"acting-user">>)
     || X <- [<<"topic1">>, <<"topic2">>]],
    ok.

topic_permission_checks(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, ?MODULE, clear_tables, []),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
        ?MODULE, topic_permission_checks1, [Config]).

topic_permission_checks1(_Config) ->
    rabbit_vhost:add(<<"/">>, <<"">>),
    rabbit_vhost:add(<<"other-vhost">>, <<"">>),

    rabbit_auth_backend_internal:add_user(<<"guest">>, <<"guest">>, <<"acting-user">>),
    rabbit_auth_backend_internal:add_user(<<"dummy">>, <<"dummy">>, <<"acting-user">>),

    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"/">>, <<"amq.topic">>, "^a", "^a", <<"acting-user">>
    ),
    1 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),
    0 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"dummy">>)),
    1 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"/">>)),
    0 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"other-vhost">>)),

    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"other-vhost">>, <<"amq.topic">>, ".*", ".*", <<"acting-user">>
    ),
    2 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"guest">>)),
    0 = length(rabbit_auth_backend_internal:list_user_topic_permissions(<<"dummy">>)),
    1 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"/">>)),
    1 = length(rabbit_auth_backend_internal:list_vhost_topic_permissions(<<"other-vhost">>)),

    User = #auth_user{username = <<"guest">>},
    Topic = #resource{name = <<"amq.topic">>, virtual_host = <<"/">>,
        kind = topic},
    Context = #{routing_key => <<"a.b.c">>},
    Permissions = [write, read],
    %% user has access to exchange, routing key matches
    [true = rabbit_auth_backend_internal:check_topic_access(
        User,
        Topic,
        Perm,
        Context
    ) || Perm <- Permissions],
    %% user has access to exchange, routing key does not match
    [false = rabbit_auth_backend_internal:check_topic_access(
        User,
        Topic,
        Perm,
        #{routing_key => <<"x.y.z">>}
    ) || Perm <- Permissions],
    %% user has access to exchange but not on this vhost
    %% let pass when there's no match
    [true = rabbit_auth_backend_internal:check_topic_access(
        User,
        Topic#resource{virtual_host = <<"fancyvhost">>},
        Perm,
        Context
    ) || Perm <- Permissions],
    %% user does not have access to exchange
    %% let pass when there's no match
    [true = rabbit_auth_backend_internal:check_topic_access(
        #auth_user{username = <<"dummy">>},
        Topic,
        Perm,
        Context
    ) || Perm <- Permissions],

    %% expand variables
    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"other-vhost">>, <<"amq.topic">>,
        "services.{vhost}.accounts.{username}.notifications",
        "services.{vhost}.accounts.{username}.notifications", <<"acting-user">>
    ),
    %% routing key OK
    [true = rabbit_auth_backend_internal:check_topic_access(
        User,
        Topic#resource{virtual_host = <<"other-vhost">>},
        Perm,
        #{routing_key   => <<"services.other-vhost.accounts.guest.notifications">>,
          variable_map  => #{
              <<"username">> => <<"guest">>,
              <<"vhost">>    => <<"other-vhost">>
          }
        }
    ) || Perm <- Permissions],
    %% routing key KO
    [false = rabbit_auth_backend_internal:check_topic_access(
        User,
        Topic#resource{virtual_host = <<"other-vhost">>},
        Perm,
        #{routing_key   => <<"services.default.accounts.dummy.notifications">>,
          variable_map  => #{
              <<"username">> => <<"guest">>,
              <<"vhost">>    => <<"other-vhost">>
          }
        }
    ) || Perm <- Permissions],

    %% a variable value is substituted literally: regex metacharacters in the
    %% value must not widen the pattern, e.g. "-" inside a "[...]" class
    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"other-vhost">>, <<"amq.topic">>,
        "^[{client_id}]-sensors$", "^[{client_id}]-sensors$", <<"acting-user">>
    ),
    Check = fun(ClientId, RoutingKey, Perm) ->
                    rabbit_auth_backend_internal:check_topic_access(
                      User, Topic#resource{virtual_host = <<"other-vhost">>}, Perm,
                      #{routing_key  => RoutingKey,
                        variable_map => #{<<"client_id">> => ClientId}})
            end,
    [begin
         true  = Check(<<"a-z">>, <<"a-sensors">>, Perm),
         false = Check(<<"a-z">>, <<"b-sensors">>, Perm),
         true  = Check(<<"a">>,   <<"a-sensors">>, Perm),
         false = Check(<<"a">>,   <<"b-sensors">>, Perm)
     end || Perm <- Permissions],

    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"other-vhost">>, <<"amq.topic">>,
        "^dev\\.{client_id}(\\.|$)", "^dev\\.{client_id}(\\.|$)", <<"acting-user">>
    ),
    [begin
         true  = Check(<<"abc">>, <<"dev.abc.x">>, Perm),
         true  = Check(<<"a.b">>, <<"dev.a.b.x">>, Perm),
         false = Check(<<"abc">>, <<"dev.*.x">>, Perm)
     end || Perm <- Permissions],
    true  = Check(<<"*">>, <<"dev.*.x">>, write),
    false = Check(<<"*">>, <<"dev.*.x">>, read),
    false = Check(<<"#">>, <<"dev.#">>, read),
    false = Check(<<"a.*">>, <<"dev.a.*">>, read),
    true  = Check(<<"dev*1">>, <<"dev.dev*1.x">>, read),

    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"other-vhost">>, <<"amq.topic">>,
        "^public\\.", "^public\\.", <<"acting-user">>
    ),
    [true = Check(<<"*">>, <<"public.*">>, Perm) || Perm <- Permissions],

    rabbit_auth_backend_internal:set_topic_permissions(
        <<"guest">>, <<"other-vhost">>, <<"amq.topic">>,
        "^{vhost}\\.{username}\\.", "^{vhost}\\.{username}\\.", <<"acting-user">>
    ),
    CheckUser = fun(Username, VHost, RoutingKey, Perm) ->
                        rabbit_auth_backend_internal:check_topic_access(
                          User, Topic#resource{virtual_host = <<"other-vhost">>}, Perm,
                          #{routing_key  => RoutingKey,
                            variable_map => #{<<"username">> => Username,
                                              <<"vhost">>    => VHost}})
                end,
    [true = CheckUser(<<"u">>, <<"v">>, <<"v.u.x">>, Perm) || Perm <- Permissions],
    true  = CheckUser(<<"*">>, <<"v">>, <<"v.*.x">>, write),
    false = CheckUser(<<"*">>, <<"v">>, <<"v.*.x">>, read),
    false = CheckUser(<<"#.example">>, <<"v">>, <<"v.#.example.x">>, read),
    false = CheckUser(<<"u">>, <<"*">>, <<"*.u.x">>, read),

    ok.

topic_permission_projection(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
        ?MODULE, topic_permission_projection1, [Config]).

topic_permission_projection1(_Config) ->
    clear_tables(),
    rabbit_vhost:add(<<"/">>, <<"acting-user">>),
    rabbit_vhost:add(<<"other-vhost">>, <<"acting-user">>),
    rabbit_auth_backend_internal:add_user(<<"guest">>, <<"guest">>, <<"acting-user">>),

    User = #auth_user{username = <<"guest">>},
    Check = fun(VHost, RoutingKey) ->
                    Topic = #resource{name = <<"amq.topic">>,
                                      virtual_host = VHost,
                                      kind = topic},
                    rabbit_auth_backend_internal:check_topic_access(
                      User, Topic, write, #{routing_key => RoutingKey})
            end,

    ok = rabbit_auth_backend_internal:set_topic_permissions(
           <<"guest">>, <<"/">>, <<"amq.topic">>, "^a", "^a", <<"acting-user">>),
    true = Check(<<"/">>, <<"a.b">>),
    false = Check(<<"/">>, <<"x.y">>),

    ok = rabbit_auth_backend_internal:set_topic_permissions(
           <<"guest">>, <<"/">>, <<"amq.topic">>, "^x", "^x", <<"acting-user">>),
    false = Check(<<"/">>, <<"a.b">>),
    true = Check(<<"/">>, <<"x.y">>),

    ok = rabbit_auth_backend_internal:clear_topic_permissions(
           <<"guest">>, <<"/">>, <<"acting-user">>),
    true = Check(<<"/">>, <<"a.b">>),
    ?assertEqual(0, ets:info(rabbit_khepri_topic_permission, size)),

    ok = rabbit_auth_backend_internal:set_topic_permissions(
           <<"guest">>, <<"other-vhost">>, <<"amq.topic">>, "^a", "^a", <<"acting-user">>),
    false = Check(<<"other-vhost">>, <<"x.y">>),
    ok = rabbit_vhost:delete(<<"other-vhost">>, <<"acting-user">>),
    true = Check(<<"other-vhost">>, <<"x.y">>),
    ?assertEqual(0, ets:info(rabbit_khepri_topic_permission, size)),

    ok = rabbit_auth_backend_internal:set_topic_permissions(
           <<"guest">>, <<"/">>, <<"amq.topic">>, "^a", "^a", <<"acting-user">>),
    false = Check(<<"/">>, <<"x.y">>),
    ok = rabbit_auth_backend_internal:delete_user(<<"guest">>, <<"acting-user">>),
    true = Check(<<"/">>, <<"x.y">>),
    ?assertEqual(0, ets:info(rabbit_khepri_topic_permission, size)),
    ok.

%% Topic permission checks must fail closed on metadata store errors.
topic_permission_khepri_error_fails_closed(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
        ?MODULE, topic_permission_khepri_error_fails_closed1, [Config]).

topic_permission_khepri_error_fails_closed1(_Config) ->
    clear_tables(),
    rabbit_vhost:add(<<"/">>, <<"acting-user">>),
    rabbit_auth_backend_internal:add_user(<<"guest">>, <<"guest">>, <<"acting-user">>),
    ok = rabbit_auth_backend_internal:set_topic_permissions(
           <<"guest">>, <<"/">>, <<"amq.topic">>, "^a", "^a", <<"acting-user">>),

    User = #auth_user{username = <<"guest">>},
    InternalUser = #user{username = <<"guest">>,
                         authz_backends = [{rabbit_auth_backend_internal, none}]},
    Topic = #resource{name = <<"amq.topic">>, virtual_host = <<"/">>,
                      kind = topic},
    Context = #{routing_key => <<"secret.key">>},

    %% Baseline: routing key does not match "^a", so access is denied
    false = rabbit_auth_backend_internal:check_topic_access(
              User, Topic, write, Context),
    ?assertExit(
       #amqp_error{name = access_refused,
                   explanation = "write access to topic 'secret.key' in "
                                 "exchange 'amq.topic' in vhost '/' refused "
                                 "for user 'guest'"},
       rabbit_access_control:check_topic_access(
         InternalUser, Topic, write, Context)),

    ok = unregister_topic_permission_projection(),
    false = rabbit_auth_backend_internal:check_topic_access(
              User, Topic, write, Context),

    %% Mock rabbit_khepri:get to simulate a Khepri timeout
    ok = meck:new(rabbit_khepri, [passthrough]),
    meck:expect(rabbit_khepri, get,
                fun(_Path) -> {error, timeout} end),
    try
        %% Must return {error, timeout}, not 'true'
        {error, timeout} = rabbit_auth_backend_internal:check_topic_access(
                             User, Topic, write, Context),
        %% Also test with noproc
        meck:expect(rabbit_khepri, get,
                    fun(_Path) -> {error, noproc} end),
        {error, noproc} = rabbit_auth_backend_internal:check_topic_access(
                            User, Topic, write, Context),
        ?assertExit(
           #amqp_error{name = access_refused,
                       explanation = "write access to topic 'secret.key' in "
                                     "exchange 'amq.topic' in vhost '/' refused "
                                     "for user 'guest', backend "
                                     "rabbit_auth_backend_internal returned an "
                                     "error: noproc"},
           rabbit_access_control:check_topic_access(
             InternalUser, Topic, write, Context))
    after
        meck:unload(rabbit_khepri),
        ok = rabbit_khepri:register_projections()
    end,

    %% After unmocking, normal behavior resumes
    false = rabbit_auth_backend_internal:check_topic_access(
              User, Topic, write, Context),
    true = rabbit_auth_backend_internal:check_topic_access(
             User, Topic, write, #{routing_key => <<"a.b.c">>}),
    ok.

%% Property: for any error reason, check_topic_access must propagate it.
topic_permission_khepri_error_fails_closed_prop(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0,
        ?MODULE, topic_permission_khepri_error_fails_closed_prop1, [Config]).

topic_permission_khepri_error_fails_closed_prop1(_Config) ->
    clear_tables(),
    rabbit_vhost:add(<<"/">>, <<"acting-user">>),
    rabbit_auth_backend_internal:add_user(<<"guest">>, <<"guest">>, <<"acting-user">>),
    ok = rabbit_auth_backend_internal:set_topic_permissions(
           <<"guest">>, <<"/">>, <<"amq.topic">>, "^a", "^a", <<"acting-user">>),
    ok = unregister_topic_permission_projection(),
    ok = meck:new(rabbit_khepri, [passthrough]),
    try
        Property = fun() -> khepri_error_fails_closed_prop() end,
        rabbit_ct_proper_helpers:run_proper(Property, [], 100)
    after
        meck:unload(rabbit_khepri),
        ok = rabbit_khepri:register_projections()
    end,
    ok.

khepri_error_fails_closed_prop() ->
    ?FORALL(
       {ErrorReason, RoutingKey, Permission},
       {khepri_error_reason(), topic_routing_key(), oneof([read, write])},
       begin
           meck:expect(rabbit_khepri, get,
                       fun(_Path) -> {error, ErrorReason} end),
           User = #auth_user{username = <<"guest">>},
           Topic = #resource{name = <<"amq.topic">>, virtual_host = <<"/">>,
                             kind = topic},
           Context = #{routing_key => RoutingKey},
           Result = rabbit_auth_backend_internal:check_topic_access(
                      User, Topic, Permission, Context),
           ?WHENFAIL(
              ct:pal("FAIL: error=~p, routing_key=~p, perm=~p, result=~p",
                     [ErrorReason, RoutingKey, Permission, Result]),
              Result =:= {error, ErrorReason})
       end).

khepri_error_reason() ->
    oneof([timeout, noproc,
           {timeout, {gen_server, call, [fake_pid]}},
           {nodedown, 'node@host'},
           {no_more_servers_to_try, []},
           {badmatch, undefined}]).

topic_routing_key() ->
    oneof([<<"a.b.c">>, <<"secret.key">>, <<"public.1">>,
           <<"x.y.z">>, <<"">>,
           ?LET(Parts,
                non_empty(list(oneof([<<"a">>, <<"b">>, <<"secret">>,
                                      <<"public">>, <<"x">>]))),
                iolist_to_binary(lists:join(<<".">>, Parts)))]).

unregister_topic_permission_projection() ->
    khepri:unregister_projections(rabbit_khepri:get_store_id(),
                                  [rabbit_khepri_topic_permission]).

clear_tables() ->
    ok = rabbit_db_vhost:clear(),
    ok = rabbit_db_user:clear().

set_topic_permissions(Config, WritePat, ReadPat) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, rabbit_auth_backend_internal, set_topic_permissions,
           [<<"guest">>, <<"/">>, <<"amq.topic">>, WritePat, ReadPat, <<"acting-user">>]).

clear_topic_permissions(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, rabbit_auth_backend_internal, clear_topic_permissions,
           [<<"guest">>, <<"/">>, <<"acting-user">>]).

assert_channel_down(Ch, Reason) ->
    receive {'DOWN', _MonitorRef, process, Ch,
             {shutdown,
              {server_initiated_close, 403, Reason}}} ->
                ok
    after 30_000 ->
              ct:fail({did_not_receive, Reason})
    end.
