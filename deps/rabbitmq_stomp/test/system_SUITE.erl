%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(system_SUITE).

-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include("rabbit_stomp.hrl").
-include("rabbit_stomp_frame.hrl").
-include("rabbit_stomp_headers.hrl").

-define(QUEUE, <<"TestQueue">>).
-define(QUEUE_QQ, <<"TestQueueQQ">>).
-define(DESTINATION, <<"/amq/queue/TestQueue">>).
-define(DESTINATION_QQ, <<"/amq/queue/TestQueueQQ">>).
-define(AUTHZ_TOPIC, <<"TestUnsubscribeAuthzTopic">>).
-define(AUTHZ_TOPIC_DESTINATION, <<"/topic/TestUnsubscribeAuthzTopic">>).
-define(AUTHZ_SUBSCRIPTION_ID, <<"authz-subscription">>).
%% Stands in for another connection's durable subscription queue: it matches
%% the same configure pattern, so a configure check alone would not protect it.
-define(AUTHZ_BYSTANDER_QUEUE, <<"stomp-subscription-bystander">>).
-define(AUTHZ_USER, <<"stomp-authz-user">>).
-define(AUTHZ_PASSWORD, <<"pass">>).
%% Least privilege for a durable topic subscriber: its own subscription queues.
-define(AUTHZ_CONFIGURE, <<"^stomp-subscription-.*">>).
-define(UNSUBSCRIBE_QUEUE, <<"TestUnsubscribeQueue">>).
-define(UNSUBSCRIBE_QUEUE_QQ, <<"TestUnsubscribeQueueQQ">>).
-define(UNSUBSCRIBE_STREAM, <<"TestUnsubscribeStream">>).
-define(MULTIACK_QUEUE_A, <<"TestMultiAckQueueA">>).
-define(MULTIACK_QUEUE_B, <<"TestMultiAckQueueB">>).
-define(UNSUBSCRIBE_DESTINATION, <<"/amq/queue/TestUnsubscribeQueue">>).
-define(UNSUBSCRIBE_DESTINATION_QQ, <<"/amq/queue/TestUnsubscribeQueueQQ">>).
-define(UNSUBSCRIBE_STREAM_DESTINATION, <<"/amq/queue/TestUnsubscribeStream">>).
-define(MULTIACK_DESTINATION_A, <<"/amq/queue/TestMultiAckQueueA">>).
-define(MULTIACK_DESTINATION_B, <<"/amq/queue/TestMultiAckQueueB">>).
-define(BIND_FAIL_QUEUE, <<"TestSubscribeBindFailQueue">>).
-define(AMQP_1_0_QUEUE, <<"TestAmqp10ConsumerQueue">>).
-define(MAX_MSG_SIZE_QUEUE, <<"TestMaxMessageSizeQueue">>).
-define(MAX_MSG_SIZE_DESTINATION, <<"/amq/queue/TestMaxMessageSizeQueue">>).

all() ->
    [{group, version_to_group_name(V)} || V <- ?SUPPORTED_VERSIONS] ++
    [{group, unsubscribe_authz},
     {group, default_queue_type}].

groups() ->
    Tests = [
        publish_no_dest_error,
        publish_unauthorized_error,
        declare_with_authorised_dlx,
        declare_with_restricted_dlx,
        declare_without_dlx,
        redeclare_existing_queue_with_restricted_dlx,
        subscribe_error,
        subscribe_to_exclusive_queue_of_another_connection,
        subscribe_to_own_exclusive_queue,
        reserved_queue_names_are_refused,
        queue_name_cr_lf_is_stripped,
        queue_name_of_only_cr_lf_is_refused,
        malformed_headers_are_refused,
        error_frame_with_non_latin1_text_case1,
        error_frame_with_non_latin1_text_case2,
        error_frame_with_non_latin1_text_case3,
        error_frame_with_utf8_encoded_text,
        empty_queue_name_is_ignored_for_transient_subscription,
        stream_offset_is_refused_for_classic_queue,
        subscribe_binding_failure_keeps_queue_messages,
        subscribe,
        subscribe_with_x_priority,
        unsubscribe_ack,
        unsubscribe_multiack_prune,
        multiack_prune_is_connection_wide,
        unsubscribe_transaction_ack,
        unsubscribe_transaction_multiack_prune,
        transaction_ack_then_nack_same_delivery,
        unsubscribe_nack_individual,
        unsubscribe_nack_discard,
        unsubscribe_ack_stream,
        subscribe_ack,
        publisher_cannot_forge_ack_headers,
        ack_auto_delivery_errors,
        reused_subscription_id_keeps_ack_mode,
        send,
        send_with_expiration_limit,
        send_with_invalid_expiration,
        transaction_with_invalid_expiration,
        send_with_negative_priority,
        send_with_negative_priority_to_amqp_1_0_consumer,
        send_body_larger_than_max_message_size_is_rejected,
        delete_queue_subscribe,
        durable_resubscribe_pipelined_classic,
        durable_resubscribe_pipelined_stream,
        durable_resubscribe_pipelined_quorum,
        durable_resubscribe_pipelined_quorum_without_publish,
        temp_destination_queue,
        temp_destination_in_send,
        blank_destination_in_send,
        stream_filtering,
        transaction_limit,
        transaction_body_limit,
        transaction_body_limit_is_released,
        commit_of_failed_transaction_has_no_receipt,
        commit_of_unknown_long_transaction_id,
        send_unroutable_with_receipt,
        global_counters,
        global_counters_after_close,
        delivery_counters,
        consumer_counter_after_server_cancel,
        stream_readers_closed_with_connection
    ],

    AuthzTests = [durable_unsubscribe_ignores_frame_queue_name,
                  durable_unsubscribe_requires_configure_permission],

    DQTTests = [queue_send_uses_vhost_default_queue_type,
                vhost_default_queue_type_overrides_node_wide_one,
                x_queue_type_header_overrides_vhost_default_queue_type,
                transient_subscription_is_classic_with_quorum_default,
                durable_subscription_uses_vhost_default_queue_type,
                redeclare_with_same_arguments_succeeds,
                redeclare_after_vhost_default_queue_type_change_is_rejected,
                redeclare_queue_without_stored_queue_type,
                declare_with_invalid_argument_is_refused,
                topic_subscription_with_queue_type,
                malformed_durable_is_refused,
                prefetch_count_above_limit_is_refused,
                stream_subscription_with_auto_ack_creates_no_queue,
                failed_subscription_deletes_only_its_own_queue,
                failed_binding_deletes_new_queue,
                malformed_auto_delete_is_ignored,
                exclusive_queue_is_not_durable,
                exclusive_quorum_queue_is_durable_and_not_exclusive,
                declare_matches_amqp_0_9_1,
                declare_with_valid_expires_applies_it,
                queue_limit_applies_to_new_queues_only,
                existing_queue_of_disabled_type_is_usable,
                temp_queue_is_classic_with_quorum_default,
                temp_queue_refused_at_queue_limit,
                temp_queue_uses_amq_gen_prefix],

    [{version_to_group_name(V), [sequence], Tests}
     || V <- ?SUPPORTED_VERSIONS] ++
    [{unsubscribe_authz, [], AuthzTests},
     {default_queue_type, [], DQTTests}].

version_to_group_name(V) ->
    list_to_atom(re:replace("version_" ++ V,
                            "\\.",
                            "_",
                            [global, {return, list}])).

init_per_suite(Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config,
                                           [{rmq_nodename_suffix, ?MODULE}]),
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config1,
      rabbit_ct_broker_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(Group, Config)
  when Group =:= unsubscribe_authz;
       Group =:= default_queue_type ->
    rabbit_ct_helpers:set_config(
      Config, [{version, lists:last(?SUPPORTED_VERSIONS)}]);
init_per_group(Group, Config) ->
    Suffix = string:sub_string(atom_to_list(Group), 9),
    Version = re:replace(Suffix, "_", ".", [global, {return, list}]),
    rabbit_ct_helpers:set_config(Config, [{version, Version}]).

end_per_group(_Group, Config) -> Config.

init_per_testcase(TestCase, Config) ->
    case rabbit_ct_helpers:is_mixed_versions() andalso
         lists:member(TestCase, tests_with_new_behavior()) of
        true ->
            {skip, "Should not run in mixed version environments"};
        false ->
            init_per_testcase1(TestCase, Config)
    end.

tests_with_new_behavior() ->
    [subscribe_to_exclusive_queue_of_another_connection,
     reserved_queue_names_are_refused,
     queue_name_cr_lf_is_stripped,
     queue_name_of_only_cr_lf_is_refused,
     malformed_headers_are_refused,
     empty_queue_name_is_ignored_for_transient_subscription,
     error_frame_with_non_latin1_text_case1,
     error_frame_with_non_latin1_text_case2,
     error_frame_with_non_latin1_text_case3,
     error_frame_with_utf8_encoded_text,
     stream_offset_is_refused_for_classic_queue,
     commit_of_failed_transaction_has_no_receipt,
     transaction_body_limit,
     transaction_body_limit_is_released,
     send_unroutable_with_receipt,
     global_counters_after_close,
     consumer_counter_after_server_cancel,
     stream_readers_closed_with_connection,
     temp_queue_uses_amq_gen_prefix].

init_per_testcase1(TestCase, Config) ->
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
    init_per_testcase0(TestCase, Config1).

end_per_testcase(TestCase, Config) ->
    cleanup_per_testcase0(TestCase, Config),
    Connection = ?config(amqp_connection, Config),
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:disconnect(Client),
    amqp_channel:close(Channel),
    amqp_connection:close(Connection),
    end_per_testcase0(TestCase, Config).

init_per_testcase0(publish_unauthorized_error, Config) ->
    Channel = ?config(amqp_channel, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = <<"RestrictedQueue">>,
                                                    durable     = true,
                                                    auto_delete = true}),

    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, add_user,
                                 [<<"user">>, <<"pass">>, <<"acting-user">>]),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_permissions, [
        <<"user">>, <<"/">>, <<"nothing">>, <<"nothing">>, <<"nothing">>, <<"acting-user">>]),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, ClientFoo} = rabbit_stomp_client:connect(Version, "user", "pass", StompPort),
    rabbit_ct_helpers:set_config(Config, [{client_foo, ClientFoo}]);
init_per_testcase0(TestCase, Config)
  when TestCase =:= declare_with_authorised_dlx;
       TestCase =:= declare_with_restricted_dlx;
       TestCase =:= declare_without_dlx;
       TestCase =:= redeclare_existing_queue_with_restricted_dlx ->
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, add_user,
                                 [<<"stompuser">>, <<"pass">>, <<"acting-user">>]),
    %% configure, write and read confined to the stomp.* namespace
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, set_permissions,
                                 [<<"stompuser">>, <<"/">>,
                                  <<"^stomp\\.">>, <<"^stomp\\.">>, <<"^stomp\\.">>,
                                  <<"acting-user">>]),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, ClientFoo} = rabbit_stomp_client:connect(Version, "stompuser", "pass", StompPort),
    rabbit_ct_helpers:set_config(Config, [{client_foo, ClientFoo}]);
init_per_testcase0(TestCase, Config)
  when TestCase =:= durable_unsubscribe_ignores_frame_queue_name;
       TestCase =:= durable_unsubscribe_requires_configure_permission ->
    Channel = ?config(amqp_channel, Config),
    %% a queue this connection never subscribes to
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel,
                          #'queue.declare'{queue       = ?AUTHZ_BYSTANDER_QUEUE,
                                           durable     = true,
                                           auto_delete = false}),
    rabbit_ct_broker_helpers:rpc(
      Config, 0, rabbit_auth_backend_internal, add_user,
      [?AUTHZ_USER, ?AUTHZ_PASSWORD, <<"acting-user">>]),
    ok = rabbit_ct_broker_helpers:set_permissions(
           Config, ?AUTHZ_USER, ?config(rmq_vhost, Config),
           ?AUTHZ_CONFIGURE, <<".*">>, <<".*">>),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(
                  Config, 0, tcp_port_stomp),
    {ok, AuthzClient} = rabbit_stomp_client:connect(
                          Version,
                          binary_to_list(?AUTHZ_USER),
                          binary_to_list(?AUTHZ_PASSWORD),
                          StompPort),
    rabbit_ct_helpers:set_config(
      Config, [{authz_client, AuthzClient},
               {authz_sub_queue, authz_subscription_queue(Config)}]);
init_per_testcase0(_, Config) ->
    Config.

end_per_testcase0(TestCase, Config)
  when TestCase =:= durable_unsubscribe_ignores_frame_queue_name;
       TestCase =:= durable_unsubscribe_requires_configure_permission ->
    AuthzClient = ?config(authz_client, Config),
    catch rabbit_stomp_client:disconnect(AuthzClient),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, rabbit_auth_backend_internal, delete_user,
           [?AUTHZ_USER, <<"acting-user">>]),
    _ = [delete_queue_if_present(QRes, Config)
         || QRes <- [authz_bystander_queue(Config),
                     ?config(authz_sub_queue, Config)]],
    Config;
end_per_testcase0(publish_unauthorized_error, Config) ->
    ClientFoo = ?config(client_foo, Config),
    rabbit_stomp_client:disconnect(ClientFoo),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, delete_user,
                                 [<<"user">>, <<"acting-user">>]),
    Config;
end_per_testcase0(TestCase, Config)
  when TestCase =:= declare_with_authorised_dlx;
       TestCase =:= declare_with_restricted_dlx;
       TestCase =:= declare_without_dlx;
       TestCase =:= redeclare_existing_queue_with_restricted_dlx ->
    ClientFoo = ?config(client_foo, Config),
    rabbit_stomp_client:disconnect(ClientFoo),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_auth_backend_internal, delete_user,
                                 [<<"stompuser">>, <<"acting-user">>]),
    Config;
end_per_testcase0(_, Config) ->
    Config.

cleanup_per_testcase0(_, Config) ->
    _ = [delete_test_queue(Q, Config)
         || Q <- [?UNSUBSCRIBE_QUEUE, ?UNSUBSCRIBE_QUEUE_QQ, ?UNSUBSCRIBE_STREAM,
                  ?MULTIACK_QUEUE_A, ?MULTIACK_QUEUE_B, ?BIND_FAIL_QUEUE,
                  ?AMQP_1_0_QUEUE]],
    Config.

delete_test_queue(Queue, Config) ->
    VHost = ?config(rmq_vhost, Config),
    QName = rabbit_misc:r(VHost, queue, Queue),
    case rabbit_ct_broker_helpers:rpc(
           Config, 0, rabbit_amqqueue, lookup, [QName]) of
        {ok, _} ->
            Connection = ?config(amqp_connection, Config),
            case amqp_connection:open_channel(Connection) of
                {ok, Channel} ->
                    _ = catch amqp_channel:call(
                                Channel, #'queue.delete'{queue = Queue}),
                    _ = catch amqp_channel:close(Channel),
                    Config;
                _ ->
                    Config
            end;
        _ ->
            Config
    end.
transaction_limit(Config) ->
    Client = ?config(stomp_client, Config),
    %% Open 16 transactions (the limit)
    lists:foreach(fun(I) ->
        TxId = integer_to_binary(I),
        rabbit_stomp_client:send(Client, 'BEGIN',
            [{<<"transaction">>, TxId}])
    end, lists:seq(1, 16)),

    %% The 17th should fail
    rabbit_stomp_client:send(Client, 'BEGIN',
        [{<<"transaction">>, <<"17">>}]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    <<"Transaction limit exceeded">> = maps:get(<<"message">>, Hdrs),
    ok.

transaction_body_limit(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
    Dest = {<<"destination">>, <<"/topic/transaction-body-limit">>},
    Body = binary:copy(<<"x">>, 2 * 1024 * 1024),
    Tx1 = [{<<"transaction">>, <<"tx1">>}],
    Tx2 = [{<<"transaction">>, <<"tx2">>}],
    rabbit_stomp_client:send(Client, 'BEGIN', Tx1),
    rabbit_stomp_client:send(Client, 'BEGIN', Tx2),
    [rabbit_stomp_client:send(Client, 'SEND', [Dest | Tx], [Body])
     || Tx <- [Tx1, Tx2], _ <- lists:seq(1, 32)],
    rabbit_stomp_client:send(Client, 'SEND', [Dest | Tx2], ["x"]),
    {ok, {Sock, _}, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    ?assertEqual(<<"Transaction too large">>, maps:get(<<"message">>, Hdrs)),
    ?assertEqual({error, closed}, gen_tcp:recv(Sock, 0, 30_000)).

transaction_body_limit_is_released(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, Client0} = rabbit_stomp_client:connect(Version, StompPort),
    Dest = {<<"destination">>, <<"/topic/transaction-body-limit-released">>},
    Body = binary:copy(<<"x">>, 2 * 1024 * 1024),
    Tx = [{<<"transaction">>, <<"tx">>}],
    FillTx = fun(Client) ->
                     [rabbit_stomp_client:send(Client, 'SEND', [Dest | Tx], [Body])
                      || _ <- lists:seq(1, 60)]
             end,
    rabbit_stomp_client:send(Client0, 'BEGIN', Tx),
    FillTx(Client0),
    rabbit_stomp_client:send(Client0, 'COMMIT', [{<<"receipt">>, <<"commit">>} | Tx]),
    Client1 = stomp_receive_receipt(Client0, <<"commit">>),
    rabbit_stomp_client:send(Client1, 'BEGIN', Tx),
    FillTx(Client1),
    rabbit_stomp_client:send(Client1, 'ABORT', [{<<"receipt">>, <<"abort">>} | Tx]),
    Client2 = stomp_receive_receipt(Client1, <<"abort">>),
    rabbit_stomp_client:send(Client2, 'BEGIN', Tx),
    FillTx(Client2),
    rabbit_stomp_client:send(Client2, 'BEGIN', Tx),
    FillTx(Client2),
    rabbit_stomp_client:send(Client2, 'SEND', [Dest, {<<"receipt">>, <<"send">>}], [Body]),
    Client3 = stomp_receive_receipt(Client2, <<"send">>),
    rabbit_stomp_client:send(Client3, 'COMMIT', [{<<"receipt">>, <<"commit2">>} | Tx]),
    Client4 = stomp_receive_receipt(Client3, <<"commit2">>),
    rabbit_stomp_client:disconnect(Client4).

commit_of_failed_transaction_has_no_receipt(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
    Tx = [{<<"transaction">>, <<"tx">>}],
    rabbit_stomp_client:send(Client, 'BEGIN', Tx),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"/exchange/commit-failed-missing/k">>} | Tx],
      ["hello"]),
    rabbit_stomp_client:send(Client, 'COMMIT', [{<<"receipt">>, <<"commit">>} | Tx]),
    {ok, {Sock, Buffered}, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    ?assertEqual(<<"not_found">>, maps:get(<<"message">>, Hdrs)),
    ?assertEqual([], Buffered),
    ?assertEqual({error, closed}, gen_tcp:recv(Sock, 0, 30_000)).

commit_of_unknown_long_transaction_id(Config) ->
    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:send(
      Client, 'COMMIT', [{<<"transaction">>, binary:copy(<<1>>, 100_000)}]),
    {ok, _, Hdrs, Body} = stomp_receive(Client, 'ERROR'),
    ?assertEqual(<<"Bad transaction">>, maps:get(<<"message">>, Hdrs)),
    ?assert(iolist_size(Body) < 256).

send_unroutable_with_receipt(Config) ->
    Version = ?config(version, Config),
    ProtoVer = stomp_proto_ver(Version),
    Client = ?config(stomp_client, Config),
    Dest = iolist_to_binary(["/topic/unroutable-with-receipt-", Version]),
    Dropped0 = maps:get(messages_unroutable_dropped_total, get_global_counters(Config, ProtoVer)),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, Dest}, {<<"receipt">>, <<"unroutable">>}],
      ["hello"]),
    stomp_receive_receipt(Client, <<"unroutable">>),
    ?assertEqual(Dropped0 + 1,
                 maps:get(messages_unroutable_dropped_total,
                          get_global_counters(Config, ProtoVer))).

global_counters(Config) ->
    Version = ?config(version, Config),
    ProtoVer = stomp_proto_ver(Version),
    Dest = iolist_to_binary(["/topic/counter-test-", Version]),

    C0 = get_global_counters(Config, ProtoVer),
    Pubs0 = maps:get(publishers, C0, 0),
    Cons0 = maps:get(consumers, C0, 0),
    Recv0 = maps:get(messages_received_total, C0, 0),
    Routed0 = maps:get(messages_routed_total, C0, 0),

    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE',
      [{<<"destination">>, Dest}, {<<"id">>, <<"counter-sub">>}]),

    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, Dest}], ["hello"]),

    {ok, Client1, _Hdrs, _Body} = stomp_receive(Client, 'MESSAGE'),

    C1 = get_global_counters(Config, ProtoVer),
    ?assertEqual(Pubs0 + 1, maps:get(publishers, C1)),
    ?assertEqual(Cons0 + 1, maps:get(consumers, C1)),
    ?assertEqual(Recv0 + 1, maps:get(messages_received_total, C1)),
    ?assertEqual(Routed0 + 1, maps:get(messages_routed_total, C1)),

    rabbit_stomp_client:send(
      Client1, 'UNSUBSCRIBE', [{<<"id">>, <<"counter-sub">>}]),

    rabbit_ct_helpers:await_condition(
      fun() -> maps:get(consumers, get_global_counters(Config, ProtoVer)) =:= Cons0 end,
      5_000),

    ok.

global_counters_after_close(Config) ->
    Version = ?config(version, Config),
    ProtoVer = stomp_proto_ver(Version),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Dest = iolist_to_binary(["/topic/counters-after-close-", Version]),
    Counters = fun() ->
                       C = get_global_counters(Config, ProtoVer),
                       {maps:get(publishers, C), maps:get(consumers, C)}
               end,
    ?awaitMatch({0, 0}, Counters(), 30_000),
    {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
    rabbit_stomp_client:send(Client, 'SEND', [{<<"destination">>, Dest}], ["hello"]),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, Dest}, {<<"id">>, <<"s">>},
                            {<<"receipt">>, <<"r">>}]),
    Client1 = stomp_receive_receipt(Client, <<"r">>),
    ?assertEqual({1, 1}, Counters()),
    rabbit_stomp_client:disconnect(Client1),
    ?awaitMatch({0, 0}, Counters(), 30_000),
    rabbit_ct_helpers:consistently(?_assertEqual({0, 0}, Counters()), 200, 5),

    {ok, Client2} = rabbit_stomp_client:connect(Version, StompPort),
    rabbit_stomp_client:send(Client2, 'SEND', [{<<"destination">>, Dest}], ["hello"]),
    rabbit_stomp_client:send(
      Client2, 'SEND', [{<<"destination">>, <<"/exchange/counters-after-close-missing">>}],
      ["hello"]),
    {ok, _, _, _} = stomp_receive(Client2, 'ERROR', 30_000),
    ?awaitMatch({0, 0}, Counters(), 30_000),
    rabbit_ct_helpers:consistently(?_assertEqual({0, 0}, Counters()), 200, 5).

delivery_counters(Config) ->
    Version = ?config(version, Config),
    ProtoVer = stomp_proto_ver(Version),
    Client = ?config(stomp_client, Config),
    Topic = iolist_to_binary(["/topic/delivery-counters-", Version]),
    Queue = iolist_to_binary(["/queue/delivery-counters-", Version]),
    Counters = fun() ->
                       maps:get(#{protocol => ProtoVer,
                                  queue_type => rabbit_classic_queue},
                                rabbit_ct_broker_helpers:rpc(
                                  Config, 0, rabbit_global_counters, overview, []))
               end,
    #{messages_delivered_total := D0,
      messages_delivered_consume_auto_ack_total := Auto0,
      messages_delivered_consume_manual_ack_total := Manual0,
      messages_acknowledged_total := Acked0} = Counters(),

    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, Topic}, {<<"id">>, <<"auto">>},
                            {<<"receipt">>, <<"r1">>}]),
    Client1 = stomp_receive_receipt(Client, <<"r1">>),
    rabbit_stomp_client:send(Client1, 'SEND', [{<<"destination">>, Topic}], ["hello"]),
    {ok, Client2, _, _} = stomp_receive(Client1, 'MESSAGE'),
    D1 = D0 + 1,
    Auto1 = Auto0 + 1,
    ?awaitMatch(#{messages_delivered_total := D1,
                  messages_delivered_consume_auto_ack_total := Auto1,
                  messages_delivered_consume_manual_ack_total := Manual0,
                  messages_acknowledged_total := Acked0},
                Counters(), 30_000),

    rabbit_stomp_client:send(
      Client2, 'SUBSCRIBE', [{<<"destination">>, Queue}, {<<"id">>, <<"manual">>},
                             {<<"ack">>, <<"client">>}, {<<"receipt">>, <<"r2">>}]),
    Client3 = stomp_receive_receipt(Client2, <<"r2">>),
    rabbit_stomp_client:send(Client3, 'SEND', [{<<"destination">>, Queue}], ["hello"]),
    {ok, Client4, Hdrs, _} = stomp_receive(Client3, 'MESSAGE'),
    D2 = D1 + 1,
    Manual1 = Manual0 + 1,
    ?awaitMatch(#{messages_delivered_total := D2,
                  messages_delivered_consume_auto_ack_total := Auto1,
                  messages_delivered_consume_manual_ack_total := Manual1,
                  messages_acknowledged_total := Acked0},
                Counters(), 30_000),

    rabbit_stomp_client:send(
      Client4, 'ACK', [{rabbit_stomp_util:ack_header_name(Version),
                        maps:get(rabbit_stomp_util:msg_header_name(Version), Hdrs)},
                       {<<"receipt">>, <<"r3">>}]),
    stomp_receive_receipt(Client4, <<"r3">>),
    Acked1 = Acked0 + 1,
    ?assertMatch(#{messages_acknowledged_total := Acked1}, Counters()).

consumer_counter_after_server_cancel(Config) ->
    ProtoVer = stomp_proto_ver(?config(version, Config)),
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Queue = iolist_to_binary(["server-cancel-", ?config(version, Config)]),
    Consumers = fun() -> maps:get(consumers, get_global_counters(Config, ProtoVer)) end,
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue = Queue, durable = true}),
    ?awaitMatch(0, Consumers(), 30_000),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, <<"/amq/queue/", Queue/binary>>},
                            {<<"id">>, <<"s">>}, {<<"receipt">>, <<"r">>}]),
    Client1 = stomp_receive_receipt(Client, <<"r">>),
    ?assertEqual(1, Consumers()),
    #'queue.delete_ok'{} = amqp_channel:call(Channel, #'queue.delete'{queue = Queue}),
    {ok, Client2, _, _} = stomp_receive(Client1, 'ERROR', 30_000),
    ?awaitMatch(0, Consumers(), 30_000),
    rabbit_stomp_client:disconnect(Client2),
    rabbit_ct_helpers:consistently(?_assertEqual(0, Consumers()), 200, 5).

stream_readers_closed_with_connection(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Channel = ?config(amqp_channel, Config),
    Stream = iolist_to_binary(["stream-readers-closed-", Version]),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{
                                      queue = Stream, durable = true,
                                      arguments = [{<<"x-queue-type">>, longstr, <<"stream">>}]}),
    {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, <<"/amq/queue/", Stream/binary>>},
                            {<<"id">>, <<"s">>}, {<<"ack">>, <<"client">>},
                            {<<"prefetch-count">>, <<"10">>},
                            {<<"x-stream-offset">>, <<"first">>},
                            {<<"receipt">>, <<"r">>}]),
    Client1 = stomp_receive_receipt(Client, <<"r">>),
    QName = rabbit_misc:r(?config(rmq_vhost, Config), queue, Stream),
    ?awaitMatch({_, 1}, stream_readers(QName, Config), 30_000),
    rabbit_stomp_client:disconnect(Client1),
    ?awaitMatch({_, 0}, stream_readers(QName, Config), 30_000),
    #'queue.delete_ok'{} = amqp_channel:call(Channel, #'queue.delete'{queue = Stream}),
    ok.

stream_readers(QName, Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_stream_queue, readers, [QName]).

get_global_counters(Config, ProtoVer) ->
    maps:get(#{protocol => ProtoVer},
             rabbit_ct_broker_helpers:rpc(
               Config, 0, rabbit_global_counters, overview, [])).

stomp_proto_ver("1.0") -> 'STOMP 1.0';
stomp_proto_ver("1.1") -> 'STOMP 1.1';
stomp_proto_ver("1.2") -> 'STOMP 1.2'.

publish_no_dest_error(Config) ->
    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"/exchange/non-existent">>}], ["hello"]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    <<"not_found">> = maps:get(<<"message">>, Hdrs),
    ok.

publish_unauthorized_error(Config) ->
    ClientFoo = ?config(client_foo, Config),
    rabbit_stomp_client:send(
      ClientFoo, 'SEND', [{<<"destination">>, <<"/amq/queue/RestrictedQueue">>}], ["hello"]),
    {ok, _Client1, Hdrs, _} = stomp_receive(ClientFoo, 'ERROR'),
    <<"access_refused">> = maps:get(<<"message">>, Hdrs),
    ok.

declare_with_authorised_dlx(Config) ->
    ClientFoo = ?config(client_foo, Config),
    subscribe_with_dlx(ClientFoo, <<"/queue/stomp.authorised">>, <<"stomp.target">>),
    {ok, _Client1, _Hdrs, _} = stomp_receive(ClientFoo, 'RECEIPT'),
    ok.

declare_with_restricted_dlx(Config) ->
    ClientFoo = ?config(client_foo, Config),
    subscribe_with_dlx(ClientFoo, <<"/queue/stomp.restricted">>, <<"restricted.x">>),
    {ok, _Client1, Hdrs, _} = stomp_receive(ClientFoo, 'ERROR'),
    <<"access_refused">> = maps:get(<<"message">>, Hdrs),
    QName = rabbit_misc:r(?config(rmq_vhost, Config), queue, <<"stomp.restricted">>),
    ?assertEqual({error, not_found}, lookup_queue(QName, Config)),
    ok.

redeclare_existing_queue_with_restricted_dlx(Config) ->
    Channel = ?config(amqp_channel, Config),
    ClientFoo = ?config(client_foo, Config),
    Queue = <<"stomp.existing_restricted_dlx">>,
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel,
                          #'queue.declare'{queue = Queue,
                                           durable = true,
                                           arguments = [{<<"x-dead-letter-exchange">>,
                                                         longstr, <<"restricted.x">>}]}),
    try
        subscribe_with_dlx(ClientFoo, <<"/queue/", Queue/binary>>, <<"restricted.x">>),
        {ok, _Client1, _Hdrs, _} = stomp_receive(ClientFoo, 'RECEIPT')
    after
        #'queue.delete_ok'{} = amqp_channel:call(Channel, #'queue.delete'{queue = Queue})
    end.

declare_without_dlx(Config) ->
    ClientFoo = ?config(client_foo, Config),
    rabbit_stomp_client:send(
      ClientFoo, 'SUBSCRIBE',
      [{<<"destination">>, <<"/queue/stomp.plain">>},
       {<<"id">>, <<"s0">>},
       {<<"receipt">>, <<"r0">>}]),
    {ok, _Client1, _Hdrs, _} = stomp_receive(ClientFoo, 'RECEIPT'),
    ok.

subscribe_with_dlx(Client, Destination, DLX) ->
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE',
      [{<<"destination">>, Destination},
       {<<"id">>, <<"s0">>},
       {<<"receipt">>, <<"r0">>},
       {<<"x-dead-letter-exchange">>, DLX}]).

subscribe_error(Config) ->
    Client = ?config(stomp_client, Config),
    %% SUBSCRIBE to missing queue
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION}]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    <<"not_found">> = maps:get(<<"message">>, Hdrs),
    ok.

subscribe_to_exclusive_queue_of_another_connection(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    #'queue.declare_ok'{queue = QName} =
        amqp_channel:call(Channel, #'queue.declare'{exclusive = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, <<"/amq/queue/", QName/binary>>},
                            {<<"id">>, <<"s">>}]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR', 30_000),
    ?assertEqual(<<"resource_locked">>, maps:get(<<"message">>, Hdrs)),
    ok.

subscribe_to_own_exclusive_queue(Config) ->
    Client = ?config(stomp_client, Config),
    Name = <<"own-exclusive-", (integer_to_binary(rand:uniform(1_000_000)))/binary>>,
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, <<"/queue/", Name/binary>>},
                            {<<"id">>, <<"s1">>}]),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, <<"/amq/queue/", Name/binary>>},
                            {<<"id">>, <<"s2">>}]),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"/queue/", Name/binary>>}], ["hello"]),
    {ok, _Client1, _, [<<"hello">>]} = stomp_receive(Client, 'MESSAGE', 30_000),
    ok.

reserved_queue_names_are_refused(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Dest = iolist_to_binary(["/topic/reserved-queue-names-", Version]),
    Frames = [{'SEND', [{<<"destination">>, <<"/queue/amq.reserved">>}]},
              {'SUBSCRIBE', [{<<"destination">>, Dest}, {<<"id">>, <<"s">>},
                             {<<"x-queue-name">>, <<"amq.reserved">>}]}],
    lists:foreach(
      fun({Command, Headers}) ->
              {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
              rabbit_stomp_client:send(Client, Command, Headers, ["hello"]),
              {ok, _, Hdrs, _} = stomp_receive(Client, 'ERROR'),
              ?assertEqual({Command, <<"access_refused">>},
                           {Command, maps:get(<<"message">>, Hdrs)})
      end, Frames),
    VHost = ?config(rmq_vhost, Config),
    ?assertEqual({error, not_found},
                 lookup_queue(rabbit_misc:r(VHost, queue, <<"amq.reserved">>), Config)).

%% STOMP 1.2 is the first version that escapes CR in header values.
queue_name_cr_lf_is_stripped(Config) ->
    queue_name_cr_lf_is_stripped(?config(version, Config), Config).

queue_name_cr_lf_is_stripped("1.2", Config) ->
    Client = ?config(stomp_client, Config),
    VHost = ?config(rmq_vhost, Config),
    [begin
         rabbit_stomp_client:send(
           Client, 'SEND', [{<<"destination">>, Dest},
                            {<<"receipt">>, <<"r">>}], ["hello"]),
         stomp_receive_receipt(Client, <<"r">>),
         QName = rabbit_misc:r(VHost, queue, Stripped),
         ?assertMatch({ok, _}, lookup_queue(QName, Config)),
         rabbit_stomp_client:send(
           Client, 'SUBSCRIBE', [{<<"destination">>, Dest},
                                 {<<"id">>, Stripped}]),
         {ok, _, _, Body} = stomp_receive(Client, 'MESSAGE'),
         ?assertEqual(<<"hello">>, iolist_to_binary(lists:reverse(Body))),
         rabbit_stomp_client:send(
           Client, 'UNSUBSCRIBE', [{<<"id">>, Stripped},
                                   {<<"receipt">>, <<"u">>}]),
         stomp_receive_receipt(Client, <<"u">>),
         delete_queue_if_present(QName, Config)
     end || {Dest, Stripped} <- [{<<"/queue/cr-lf-\r\nstripped">>, <<"cr-lf-stripped">>},
                                 {<<"cr-lf-\r\nbare">>, <<"cr-lf-bare">>}]],
    ok;
queue_name_cr_lf_is_stripped(_Version, _Config) ->
    ok.

queue_name_of_only_cr_lf_is_refused(Config) ->
    queue_name_of_only_cr_lf_is_refused(?config(version, Config), Config).

queue_name_of_only_cr_lf_is_refused("1.2", Config) ->
    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"/queue/\r\n">>}], ["hello"]),
    {ok, _, Hdrs, Body} = stomp_receive(Client, 'ERROR'),
    ?assertEqual(<<"Invalid destination">>, maps:get(<<"message">>, Hdrs)),
    ?assertNotEqual(nomatch, binary:match(iolist_to_binary(lists:reverse(Body)),
                                          <<"Destination cannot be blank">>));
queue_name_of_only_cr_lf_is_refused(_Version, _Config) ->
    ok.

malformed_headers_are_refused(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Topic = iolist_to_binary(["/topic/malformed-headers-", Version]),
    StreamQueueName = iolist_to_binary(["malformed-headers-stream-", Version]),
    StreamQueue = <<"/queue/", StreamQueueName/binary>>,
    Cases = [{'SEND', [{<<"destination">>, Topic}, {<<"x-message-ttl">>, <<"60s">>}],
              <<"precondition_failed">>},
             {'SUBSCRIBE', [{<<"destination">>, Topic}, {<<"id">>, <<"s">>},
                            {<<"x-priority">>, <<"abc">>}],
              <<"precondition_failed">>},
             {'SUBSCRIBE', [{<<"destination">>, Topic}, {<<"id">>, <<"s">>},
                            {<<"x-stream-offset">>, <<"offset=abc">>}],
              <<"precondition_failed">>},
             {'SUBSCRIBE', [{<<"destination">>, Topic}, {<<"durable">>, <<"True">>}],
              <<"Missing Header">>},
             {'SUBSCRIBE', [{<<"destination">>, Topic}, {<<"id">>, <<"s">>},
                            {<<"durable">>, <<"true">>}, {<<"x-queue-name">>, <<>>}],
              <<"Invalid x-queue-name">>},
             {'SUBSCRIBE', [{<<"destination">>, Topic}, {<<"id">>, <<"s">>},
                            {<<"durable">>, <<"true">>}, {<<"x-queue-name">>, <<" ">>}],
              <<"Invalid x-queue-name">>},
             {'SUBSCRIBE', [{<<"destination">>, Topic}, {<<"id">>, <<"/temp-queue/x">>}],
              <<"Invalid id">>},
             {'SUBSCRIBE', [{<<"destination">>, StreamQueue}, {<<"id">>, <<"s">>},
                            {<<"ack">>, <<"client">>}, {<<"prefetch-count">>, <<"10">>},
                            {<<"durable">>, <<"true">>}, {<<"auto-delete">>, <<"false">>},
                            {<<"x-queue-type">>, <<"stream">>},
                            {<<"x-stream-offset">>, <<"offset=abc">>}],
              <<"precondition_failed">>},
             {'UNSUBSCRIBE', [{<<"destination">>, Topic}, {<<"durable">>, <<"True">>}],
              <<"Missing Header">>}],
    lists:foreach(
      fun({Command, Headers, Expected}) ->
              {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
              rabbit_stomp_client:send(Client, Command, Headers, ["hello"]),
              {ok, _, Hdrs, _} = stomp_receive(Client, 'ERROR'),
              ?assertEqual({Command, Headers, Expected},
                           {Command, Headers, maps:get(<<"message">>, Hdrs)})
      end, Cases),
    ?assertEqual({error, not_found},
                 rabbit_ct_broker_helpers:rpc(
                   Config, 0, rabbit_amqqueue, lookup,
                   [rabbit_misc:r(<<"/">>, queue, StreamQueueName)])).

error_frame_with_non_latin1_text_case1(Config) ->
    error_frame_with_non_latin1_text(Config, "amériques.canada.québec").

error_frame_with_non_latin1_text_case2(Config) ->
    error_frame_with_non_latin1_text(Config, "भारत.दिल्ली").

error_frame_with_non_latin1_text_case3(Config) ->
    error_frame_with_non_latin1_text(Config, "ไทย.กรุงเทพ").

error_frame_with_non_latin1_text(Config, Name) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Exchange = unicode:characters_to_binary(Name),
    {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, <<"/exchange/", Exchange/binary>>},
                            {<<"id">>, <<"s">>}]),
    {ok, _, Hdrs, Body} = stomp_receive(Client, 'ERROR'),
    ?assertEqual(<<"not_found">>, maps:get(<<"message">>, Hdrs)),
    ?assertNotEqual(nomatch, binary:match(iolist_to_binary(Body), Exchange)).

error_frame_with_utf8_encoded_text(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Channel = ?config(amqp_channel, Config),
    Exchange = <<"lrx-utf8-", (list_to_binary(Version))/binary>>,
    Key = unicode:characters_to_binary("日本"),
    #'exchange.declare_ok'{} = amqp_channel:call(
                                 Channel, #'exchange.declare'{exchange = Exchange,
                                                              type = <<"x-local-random">>}),
    try
        {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
        rabbit_stomp_client:send(
          Client, 'SUBSCRIBE', [{<<"destination">>, <<"/exchange/", Exchange/binary, "/", Key/binary>>},
                                {<<"id">>, <<"s">>}]),
        {ok, _, Hdrs, Body} = stomp_receive(Client, 'ERROR'),
        ?assertEqual(<<"precondition_failed">>, maps:get(<<"message">>, Hdrs)),
        ?assertNotEqual(nomatch, binary:match(iolist_to_binary(lists:reverse(Body)), Key))
    after
        #'exchange.delete_ok'{} = amqp_channel:call(Channel, #'exchange.delete'{exchange = Exchange})
    end.

empty_queue_name_is_ignored_for_transient_subscription(Config) ->
    Version = ?config(version, Config),
    Client = ?config(stomp_client, Config),
    VHost = ?config(rmq_vhost, Config),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, iolist_to_binary(["/topic/empty-queue-name-", Version])},
                            {<<"id">>, <<"s">>}, {<<"x-queue-name">>, <<>>},
                            {<<"receipt">>, <<"r">>}]),
    stomp_receive_receipt(Client, <<"r">>),
    ?assertEqual({error, not_found}, lookup_queue(rabbit_misc:r(VHost, queue, <<>>), Config)).

stream_offset_is_refused_for_classic_queue(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Channel = ?config(amqp_channel, Config),
    Queue = iolist_to_binary(["classic-with-offset-", Version]),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue = Queue, durable = true}),
    {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, <<"/amq/queue/", Queue/binary>>},
                            {<<"id">>, <<"s">>}, {<<"x-stream-offset">>, <<"first">>}]),
    {ok, _, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    ?assertEqual(<<"precondition_failed">>, maps:get(<<"message">>, Hdrs)),
    #'queue.delete_ok'{} = amqp_channel:call(Channel, #'queue.delete'{queue = Queue}),
    ok.

subscribe_binding_failure_keeps_queue_messages(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue   = ?BIND_FAIL_QUEUE,
                                                    durable = true}),
    [amqp_channel:cast(Channel,
                       #'basic.publish'{exchange    = <<>>,
                                        routing_key = ?BIND_FAIL_QUEUE},
                       #amqp_msg{payload = <<"msg">>})
     || _ <- lists:seq(1, 10)],
    ?awaitMatch(#'queue.declare_ok'{message_count = 10},
                amqp_channel:call(Channel, #'queue.declare'{queue   = ?BIND_FAIL_QUEUE,
                                                            durable = true}),
                30_000),

    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE',
      [{<<"destination">>, <<"/exchange/missing-x/key">>},
       {<<"id">>, <<"bind-fail">>},
       {<<"x-queue-name">>, ?BIND_FAIL_QUEUE},
       {<<"durable">>, <<"true">>},
       {<<"auto-delete">>, <<"false">>},
       {<<"exclusive">>, <<"false">>},
       {<<"ack">>, <<"auto">>}]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    <<"not_found">> = maps:get(<<"message">>, Hdrs),

    {ok, Channel1} = amqp_connection:open_channel(?config(amqp_connection, Config)),
    ?assertMatch(#'queue.declare_ok'{message_count = 10},
                 amqp_channel:call(Channel1, #'queue.declare'{queue   = ?BIND_FAIL_QUEUE,
                                                              durable = true})),
    ok.

subscribe(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = ?QUEUE,
                                                    durable     = true,
                                                    auto_delete = true}),

    %% subscribe and wait for receipt
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION}, {<<"receipt">>, <<"foo">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    %% send from amqp
    Method = #'basic.publish'{exchange = <<"">>, routing_key = ?QUEUE},

    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),

    {ok, _Client2, _, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    ok.

subscribe_with_x_priority(Config) ->
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    Channel = ?config(amqp_channel, Config),
    ClientA = ?config(stomp_client, Config),
    #'queue.declare_ok'{} =
    amqp_channel:call(Channel, #'queue.declare'{queue     = ?QUEUE_QQ,
                                                durable   = true,
                                                arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                                             {<<"x-single-active-consumer">>, bool, true}
                                                            ]}),

    %% subscribe and wait for receipt
    rabbit_stomp_client:send(
      ClientA, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION_QQ}, {<<"receipt">>, <<"foo">>}]),
    {ok, _ClientA1, _, _} = stomp_receive(ClientA, 'RECEIPT'),

    %% subscribe with a higher priority and wait for receipt
    {ok, ClientB} = rabbit_stomp_client:connect(Version, StompPort),
    rabbit_stomp_client:send(
      ClientB, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION_QQ},
                              {<<"receipt">>, <<"foo">>},
                              {<<"x-priority">>, <<"10">>}
                             ]),
    {ok, ClientB1, _, _} = stomp_receive(ClientB, 'RECEIPT'),

    %% send from amqp
    Method = #'basic.publish'{exchange = <<"">>, routing_key = ?QUEUE_QQ},

    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),

    %% ClientB should receive the message since it has a higher priority
    {ok, _ClientB2, _, [<<"hello">>]} = stomp_receive(ClientB1, 'MESSAGE'),
    #'queue.delete_ok'{} =
        amqp_channel:call(Channel, #'queue.delete'{queue = ?QUEUE_QQ}),
    ok.

unsubscribe_ack(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?UNSUBSCRIBE_QUEUE,
                                    durable = true}),
    %% subscribe and wait for receipt
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client">>},
                            {<<"prefetch-count">>, <<"1">>},
                            {<<"id">>, <<"subscription-id">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    %% send from amqp
    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_QUEUE},

    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),

    {ok, Client2, Hdrs1, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),

    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"goodbye">>}),

    rabbit_stomp_client:send(
      Client2, 'UNSUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                               {<<"id">>, <<"subscription-id">>},
                               {<<"receipt">>, <<"rcpt2">>}]),

    {ok, Client3, _, _} = stomp_receive(Client2, 'RECEIPT'),

    rabbit_stomp_client:send(
      Client3, 'ACK', [{rabbit_stomp_util:ack_header_name(Version),
                        maps:get(
                          rabbit_stomp_util:msg_header_name(Version), Hdrs1)},
                       {<<"receipt">>, <<"rcpt3">>}]),

    {ok, _Client4, _, _} = stomp_receive(Client3, 'RECEIPT'),
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE, 1, 0, 0),
    ok.

unsubscribe_multiack_prune(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?UNSUBSCRIBE_QUEUE,
                                    durable = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client">>},
                            {<<"prefetch-count">>, <<"5">>},
                            {<<"id">>, <<"subscription-id">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_QUEUE},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"one">>}),
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"two">>}),
    {ok, Client2, Headers1, [<<"one">>]} = stomp_receive(Client1, 'MESSAGE'),
    {ok, Client3, Headers2, [<<"two">>]} = stomp_receive(Client2, 'MESSAGE'),
    MessageHeader = rabbit_stomp_util:msg_header_name(Version),
    AckHeader = rabbit_stomp_util:ack_header_name(Version),
    Ack1 = {AckHeader, maps:get(MessageHeader, Headers1)},
    Ack2 = {AckHeader, maps:get(MessageHeader, Headers2)},

    rabbit_stomp_client:send(
      Client3, 'UNSUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                               {<<"id">>, <<"subscription-id">>},
                               {<<"receipt">>, <<"rcpt2">>}]),
    {ok, Client4, _, _} = stomp_receive(Client3, 'RECEIPT'),

    %% A multiple-at-once ack of the first delivery leaves the second one pending
    rabbit_stomp_client:send(Client4, 'ACK', [Ack1, {<<"receipt">>, <<"rcpt3">>}]),
    {ok, Client5, _, _} = stomp_receive(Client4, 'RECEIPT'),
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE, 0, 1, 0),
    rabbit_stomp_client:send(Client5, 'ACK', [Ack2, {<<"receipt">>, <<"rcpt4">>}]),
    {ok, Client6, _, _} = stomp_receive(Client5, 'RECEIPT'),
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE, 0, 0, 0),
    rabbit_stomp_client:send(Client6, 'ACK', [Ack2]),
    {ok, _Client7, ErrorHeaders, _} = stomp_receive(Client6, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),
    ok.

unsubscribe_transaction_ack(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    %% Exercise the same transition against a quorum queue.
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue     = ?UNSUBSCRIBE_QUEUE_QQ,
                                                    durable   = true,
                                                    arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION_QQ},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client">>},
                            {<<"prefetch-count">>, <<"1">>},
                            {<<"id">>, <<"subscription-id">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_QUEUE_QQ},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),
    {ok, Client2, Hdrs1, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    AckHeader = {rabbit_stomp_util:ack_header_name(Version),
                 maps:get(
                   rabbit_stomp_util:msg_header_name(Version), Hdrs1)},

    rabbit_stomp_client:send(
      Client2, 'UNSUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION_QQ},
                               {<<"id">>, <<"subscription-id">>},
                               {<<"receipt">>, <<"rcpt2">>}]),
    Client3 = stomp_receive_receipt(Client2, <<"rcpt2">>),

    rabbit_stomp_client:send(
      Client3, 'BEGIN', [{<<"transaction">>, <<"abort-me">>}, {<<"receipt">>, <<"rcpt3">>}]),
    Client4 = stomp_receive_receipt(Client3, <<"rcpt3">>),
    rabbit_stomp_client:send(
      Client4, 'ACK', [AckHeader,
                       {<<"transaction">>, <<"abort-me">>},
                       {<<"receipt">>, <<"rcpt4">>}]),
    Client5 = stomp_receive_receipt(Client4, <<"rcpt4">>),
    rabbit_stomp_client:send(
      Client5, 'ABORT', [{<<"transaction">>, <<"abort-me">>}, {<<"receipt">>, <<"rcpt5">>}]),
    Client6 = stomp_receive_receipt(Client5, <<"rcpt5">>),

    %% ABORT leaves the message held by the canceled consumer.
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE_QQ, 0, 1, 1, 30_000),
    rabbit_stomp_client:send(
      Client6, 'BEGIN', [{<<"transaction">>, <<"commit-me">>}, {<<"receipt">>, <<"rcpt6">>}]),
    Client7 = stomp_receive_receipt(Client6, <<"rcpt6">>),
    rabbit_stomp_client:send(
      Client7, 'ACK', [AckHeader,
                       {<<"transaction">>, <<"commit-me">>},
                       {<<"receipt">>, <<"rcpt7">>}]),
    Client8 = stomp_receive_receipt(Client7, <<"rcpt7">>),
    rabbit_stomp_client:send(
      Client8, 'COMMIT', [{<<"transaction">>, <<"commit-me">>}, {<<"receipt">>, <<"rcpt8">>}]),
    _Client9 = stomp_receive_receipt(Client8, <<"rcpt8">>),

    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE_QQ, 0, 0, 0, 30_000),
    ok.

unsubscribe_transaction_multiack_prune(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?UNSUBSCRIBE_QUEUE,
                                    durable = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client">>},
                            {<<"prefetch-count">>, <<"2">>},
                            {<<"id">>, <<"subscription-id">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_QUEUE},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"one">>}),
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"two">>}),
    {ok, Client2, Headers1, [<<"one">>]} = stomp_receive(Client1, 'MESSAGE'),
    {ok, Client3, Headers2, [<<"two">>]} = stomp_receive(Client2, 'MESSAGE'),
    MessageHeader = rabbit_stomp_util:msg_header_name(Version),
    AckHeader = rabbit_stomp_util:ack_header_name(Version),
    Ack1 = {AckHeader, maps:get(MessageHeader, Headers1)},
    Ack2 = {AckHeader, maps:get(MessageHeader, Headers2)},

    rabbit_stomp_client:send(
      Client3, 'UNSUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                               {<<"id">>, <<"subscription-id">>},
                               {<<"receipt">>, <<"rcpt2">>}]),
    Client4 = stomp_receive_receipt(Client3, <<"rcpt2">>),
    rabbit_stomp_client:send(
      Client4, 'BEGIN', [{<<"transaction">>, <<"tx">>}, {<<"receipt">>, <<"rcpt3">>}]),
    Client5 = stomp_receive_receipt(Client4, <<"rcpt3">>),
    rabbit_stomp_client:send(
      Client5, 'ACK', [Ack2, {<<"transaction">>, <<"tx">>},
                       {<<"receipt">>, <<"rcpt4">>}]),
    Client6 = stomp_receive_receipt(Client5, <<"rcpt4">>),
    rabbit_stomp_client:send(
      Client6, 'ACK', [Ack1, {<<"transaction">>, <<"tx">>},
                       {<<"receipt">>, <<"rcpt5">>}]),
    Client7 = stomp_receive_receipt(Client6, <<"rcpt5">>),
    rabbit_stomp_client:send(
      Client7, 'COMMIT', [{<<"transaction">>, <<"tx">>}, {<<"receipt">>, <<"rcpt6">>}]),
    Client8 = stomp_receive_receipt(Client7, <<"rcpt6">>),
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE, 0, 0, 0),

    rabbit_stomp_client:send(
      Client8, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                             {<<"receipt">>, <<"rcpt7">>},
                             {<<"id">>, <<"roundtrip">>}]),
    Client9 = stomp_receive_receipt(Client8, <<"rcpt7">>),

    %% An ack op is redundant only when an earlier action in the same
    %% commit removed it.
    rabbit_stomp_client:send(
      Client9, 'BEGIN', [{<<"transaction">>, <<"tx2">>},
                         {<<"receipt">>, <<"rcpt8">>}]),
    Client10 = stomp_receive_receipt(Client9, <<"rcpt8">>),
    rabbit_stomp_client:send(
      Client10, 'ACK', [Ack1, {<<"transaction">>, <<"tx2">>},
                        {<<"receipt">>, <<"rcpt9">>}]),
    Client11 = stomp_receive_receipt(Client10, <<"rcpt9">>),
    rabbit_stomp_client:send(
      Client11, 'COMMIT', [{<<"transaction">>, <<"tx2">>}]),
    {ok, _Client12, ErrorHeaders, _} = stomp_receive(Client11, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),
    ok.

transaction_ack_then_nack_same_delivery(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?UNSUBSCRIBE_QUEUE,
                                    durable = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client-individual">>},
                            {<<"id">>, <<"subscription-id">>}]),
    Client1 = stomp_receive_receipt(Client, <<"rcpt1">>),

    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_QUEUE},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),
    {ok, Client2, Headers, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    AckHeader = {rabbit_stomp_util:ack_header_name(Version),
                 maps:get(
                   rabbit_stomp_util:msg_header_name(Version), Headers)},

    rabbit_stomp_client:send(
      Client2, 'BEGIN', [{<<"transaction">>, <<"tx">>},
                         {<<"receipt">>, <<"rcpt2">>}]),
    Client3 = stomp_receive_receipt(Client2, <<"rcpt2">>),
    rabbit_stomp_client:send(
      Client3, 'ACK', [AckHeader, {<<"transaction">>, <<"tx">>},
                       {<<"receipt">>, <<"rcpt3">>}]),
    Client4 = stomp_receive_receipt(Client3, <<"rcpt3">>),
    rabbit_stomp_client:send(
      Client4, 'NACK', [AckHeader, {<<"transaction">>, <<"tx">>},
                        {<<"requeue">>, <<"true">>},
                        {<<"receipt">>, <<"rcpt4">>}]),
    Client5 = stomp_receive_receipt(Client4, <<"rcpt4">>),
    rabbit_stomp_client:send(
      Client5, 'COMMIT', [{<<"transaction">>, <<"tx">>}]),

    %% The ACK settled the delivery, so the NACK has nothing left to reject.
    {ok, Client6, ErrorHeaders, _} = stomp_receive(Client5, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE, 0, 0, 1),

    rabbit_stomp_client:send(
      Client6, 'SEND', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                        {<<"receipt">>, <<"rcpt5">>}], ["roundtrip"]),
    _Client7 = stomp_receive_receipt(Client6, <<"rcpt5">>),
    ok.

unsubscribe_nack_individual(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?UNSUBSCRIBE_QUEUE,
                                    durable = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client-individual">>},
                            {<<"prefetch-count">>, <<"1">>},
                            {<<"id">>, <<"subscription-id">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_QUEUE},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),
    {ok, Client2, Headers, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    NackHeader = {rabbit_stomp_util:ack_header_name(Version),
                  maps:get(
                    rabbit_stomp_util:msg_header_name(Version), Headers)},

    rabbit_stomp_client:send(
      Client2, 'UNSUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                               {<<"id">>, <<"subscription-id">>},
                               {<<"receipt">>, <<"rcpt2">>}]),
    {ok, Client3, _, _} = stomp_receive(Client2, 'RECEIPT'),
    rabbit_stomp_client:send(
      Client3, 'NACK', [NackHeader,
                        {<<"requeue">>, <<"true">>},
                        {<<"receipt">>, <<"rcpt3">>}]),
    {ok, Client4, _, _} = stomp_receive(Client3, 'RECEIPT'),
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE, 1, 0, 0),

    rabbit_stomp_client:send(Client4, 'NACK', [NackHeader]),
    {ok, _Client5, ErrorHeaders, _} = stomp_receive(Client4, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),
    ok.

unsubscribe_nack_discard(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?UNSUBSCRIBE_QUEUE,
                                    durable = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client-individual">>},
                            {<<"prefetch-count">>, <<"1">>},
                            {<<"id">>, <<"subscription-id">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_QUEUE},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),
    {ok, Client2, Headers, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    NackHeader = {rabbit_stomp_util:ack_header_name(Version),
                  maps:get(
                    rabbit_stomp_util:msg_header_name(Version), Headers)},

    rabbit_stomp_client:send(
      Client2, 'UNSUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                               {<<"id">>, <<"subscription-id">>},
                               {<<"receipt">>, <<"rcpt2">>}]),
    {ok, Client3, _, _} = stomp_receive(Client2, 'RECEIPT'),
    rabbit_stomp_client:send(
      Client3, 'NACK', [NackHeader,
                        {<<"requeue">>, <<"false">>},
                        {<<"receipt">>, <<"rcpt3">>}]),
    {ok, _Client4, _, _} = stomp_receive(Client3, 'RECEIPT'),
    ok = await_queue_state(Config, ?UNSUBSCRIBE_QUEUE, 0, 0, 0),
    ok.

unsubscribe_ack_stream(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel,
          #'queue.declare'{queue = ?UNSUBSCRIBE_STREAM,
                           durable = true,
                           arguments = [{<<"x-queue-type">>, longstr,
                                         <<"stream">>}]}),
    Method = #'basic.publish'{exchange = <<"">>,
                              routing_key = ?UNSUBSCRIBE_STREAM},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_STREAM_DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client">>},
                            {<<"prefetch-count">>, <<"1">>},
                            {<<"x-stream-offset">>, <<"first">>},
                            {<<"id">>, <<"subscription-id">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),
    {ok, Client2, Headers, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    AckHeader = {rabbit_stomp_util:ack_header_name(Version),
                 maps:get(
                   rabbit_stomp_util:msg_header_name(Version), Headers)},

    rabbit_stomp_client:send(
      Client2, 'UNSUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_STREAM_DESTINATION},
                               {<<"id">>, <<"subscription-id">>},
                               {<<"receipt">>, <<"rcpt2">>}]),
    {ok, Client3, _, _} = stomp_receive(Client2, 'RECEIPT'),
    %% A stream ack is accepted even though the consumer is gone.
    rabbit_stomp_client:send(
      Client3, 'ACK', [AckHeader, {<<"receipt">>, <<"rcpt3">>}]),
    {ok, Client4, _, _} = stomp_receive(Client3, 'RECEIPT'),
    rabbit_stomp_client:send(Client4, 'ACK', [AckHeader]),
    {ok, _Client5, ErrorHeaders, _} = stomp_receive(Client4, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),
    ok.

%% This multi-ack behavior is a known RabbitMQ deviation from the spec:
%% https://stomp.github.io/stomp-specification-1.2.html#SUBSCRIBE_ack_Header
%% introduced in `300dcee219`.
%%
%% It won't affect a significant majority of the users but these tests document the behavior for
%% the core team's own understanding.
multiack_prune_is_connection_wide(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?MULTIACK_QUEUE_A,
                                    durable = true}),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?MULTIACK_QUEUE_B,
                                    durable = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?MULTIACK_DESTINATION_B},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client-individual">>},
                            {<<"id">>, <<"sub-b">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),
    rabbit_stomp_client:send(
      Client1, 'SUBSCRIBE', [{<<"destination">>, ?MULTIACK_DESTINATION_A},
                             {<<"receipt">>, <<"rcpt2">>},
                             {<<"ack">>, <<"client">>},
                             {<<"id">>, <<"sub-a">>}]),
    {ok, Client2, _, _} = stomp_receive(Client1, 'RECEIPT'),

    PublishB = #'basic.publish'{exchange = <<"">>,
                                routing_key = ?MULTIACK_QUEUE_B},
    amqp_channel:call(Channel, PublishB, #amqp_msg{props = #'P_basic'{},
                                                   payload = <<"one">>}),
    {ok, Client3, HeadersB, [<<"one">>]} = stomp_receive(Client2, 'MESSAGE'),
    PublishA = #'basic.publish'{exchange = <<"">>,
                                routing_key = ?MULTIACK_QUEUE_A},
    amqp_channel:call(Channel, PublishA, #amqp_msg{props = #'P_basic'{},
                                                   payload = <<"two">>}),
    {ok, Client4, HeadersA, [<<"two">>]} = stomp_receive(Client3, 'MESSAGE'),
    MessageHeader = rabbit_stomp_util:msg_header_name(Version),
    AckHeader = rabbit_stomp_util:ack_header_name(Version),
    AckB = {AckHeader, maps:get(MessageHeader, HeadersB)},
    AckA = {AckHeader, maps:get(MessageHeader, HeadersA)},

    rabbit_stomp_client:send(Client4, 'ACK', [AckA, {<<"receipt">>, <<"rcpt3">>}]),
    {ok, Client5, _, _} = stomp_receive(Client4, 'RECEIPT'),
    ok = await_queue_state(Config, ?MULTIACK_QUEUE_B, 0, 0, 1),
    rabbit_stomp_client:send(Client5, 'ACK', [AckB]),
    {ok, _Client6, ErrorHeaders, _} = stomp_receive(Client5, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),
    ok.

%% An UNSUBSCRIBE frame of a topic subscription with a durable header set to `true`
%% must delete the queue recorded on the subscription,
%% not the one named in the frame's x-queue-name header.
durable_resubscribe_pipelined_classic(Config) ->
    durable_resubscribe_pipelined(Config, []).

durable_resubscribe_pipelined_stream(Config) ->
    durable_resubscribe_pipelined(Config, [{<<"x-queue-type">>, <<"stream">>},
                                           {<<"prefetch-count">>, <<"10">>}]).

durable_resubscribe_pipelined_quorum(Config) ->
    durable_resubscribe_pipelined(Config, [{<<"x-queue-type">>, <<"quorum">>}]).

durable_resubscribe_pipelined_quorum_without_publish(Config) ->
    durable_resubscribe_pipelined(Config, [{<<"x-queue-type">>, <<"quorum">>}], false).

durable_resubscribe_pipelined(Config, ExtraHeaders) ->
    durable_resubscribe_pipelined(Config, ExtraHeaders, true).

durable_resubscribe_pipelined(Config, ExtraHeaders, PublishFirst) ->
    {Sock, _} = Client = ?config(stomp_client, Config),
    Dest = <<"/topic/pipelined-resubscribe">>,
    SubHeaders = fun(Receipt) ->
                         [{<<"destination">>, Dest},
                          {<<"id">>, <<"d">>},
                          {<<"durable">>, <<"true">>},
                          {<<"auto-delete">>, <<"false">>},
                          {<<"ack">>, <<"client">>},
                          {<<"receipt">>, Receipt}] ++ ExtraHeaders
                 end,
    Frame = fun(Command, Headers) ->
                    rabbit_stomp_frame:serialize(
                      #stomp_frame{command = Command,
                                   headers = maps:from_list(Headers),
                                   body_iolist_rev = []})
            end,
    rabbit_stomp_client:send(Client, 'SUBSCRIBE', SubHeaders(<<"r1">>)),
    Client0 = stomp_receive_receipt(Client, <<"r1">>),
    Client1 = case PublishFirst of
                  true ->
                      rabbit_stomp_client:send(
                        Client0, 'SEND', [{<<"destination">>, Dest},
                                          {<<"receipt">>, <<"r0">>}], [<<"first">>]),
                      {F1, Client00} = rabbit_stomp_client:recv(Client0),
                      {F2, Client01} = rabbit_stomp_client:recv(Client00),
                      ?assertEqual(['MESSAGE', 'RECEIPT'],
                                   lists:sort([F1#stomp_frame.command,
                                               F2#stomp_frame.command])),
                      Client01;
                  false ->
                      Client0
              end,
    ok = gen_tcp:send(Sock, [Frame('UNSUBSCRIBE', [{<<"destination">>, Dest},
                                                   {<<"id">>, <<"d">>},
                                                   {<<"durable">>, <<"true">>},
                                                   {<<"receipt">>, <<"r2">>}]),
                             Frame('SUBSCRIBE', SubHeaders(<<"r3">>))]),
    Client2 = stomp_receive_receipt(Client1, <<"r2">>),
    Client3 = stomp_receive_receipt(Client2, <<"r3">>),
    rabbit_stomp_client:send(Client3, 'SEND', [{<<"destination">>, Dest}], [<<"hello">>]),
    {ok, Client4, _, [<<"hello">>]} = stomp_receive(Client3, 'MESSAGE'),
    [QName] = [N || Q <- rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, list, [<<"/">>]),
                    #resource{name = <<"stomp-subscription", _/binary>> = N} <- [amqqueue:get_name(Q)]],
    #'queue.delete_ok'{} = amqp_channel:call(?config(amqp_channel, Config),
                                             #'queue.delete'{queue = QName}),
    {ok, _, #{<<"message">> := <<"Server cancelled subscription">>}, _} =
        stomp_receive(Client4, 'ERROR'),
    ok.

durable_unsubscribe_ignores_frame_queue_name(Config) ->
    Client = ?config(authz_client, Config),
    Bystander = authz_bystander_queue(Config),
    SubQueue = ?config(authz_sub_queue, Config),
    Client1 = authz_subscribe(Client),
    ?assertMatch({ok, _}, lookup_queue(SubQueue, Config)),
    ?assertMatch({ok, _}, lookup_queue(Bystander, Config)),
    %% the ID alone identifies the subscription
    rabbit_stomp_client:send(
      Client1, 'UNSUBSCRIBE',
      [{<<"destination">>, ?AUTHZ_TOPIC_DESTINATION},
       {<<"id">>, ?AUTHZ_SUBSCRIPTION_ID},
       {<<"durable">>, <<"true">>},
       {<<"x-queue-name">>, ?AUTHZ_BYSTANDER_QUEUE},
       {<<"receipt">>, <<"rcpt2">>}]),
    {Frame, _Client2} = rabbit_stomp_client:recv(Client1),
    ?assertMatch(#stomp_frame{command = 'RECEIPT',
                              headers = #{<<"receipt-id">> := <<"rcpt2">>}},
                 Frame),

    ?assertMatch({ok, _}, lookup_queue(Bystander, Config)),
    ?awaitMatch({error, not_found}, lookup_queue(SubQueue, Config), 30_000),
    ok.

%% Deleting the subscription's queue requires configure permission on it, so a
%% permission revoked after the subscription was created must take effect.
durable_unsubscribe_requires_configure_permission(Config) ->
    Client = ?config(authz_client, Config),
    Bystander = authz_bystander_queue(Config),
    SubQueue = ?config(authz_sub_queue, Config),
    Client1 = authz_subscribe(Client),
    ?assertMatch({ok, _}, lookup_queue(SubQueue, Config)),
    ok = rabbit_ct_broker_helpers:set_permissions(
           Config, ?AUTHZ_USER, ?config(rmq_vhost, Config),
           <<"^$">>, <<".*">>, <<".*">>),
    rabbit_stomp_client:send(
      Client1, 'UNSUBSCRIBE',
      [{<<"destination">>, ?AUTHZ_TOPIC_DESTINATION},
       {<<"id">>, ?AUTHZ_SUBSCRIPTION_ID},
       {<<"durable">>, <<"true">>},
       {<<"x-queue-name">>, ?AUTHZ_BYSTANDER_QUEUE},
       {<<"receipt">>, <<"rcpt2">>}]),
    {Frame, _Client2} = rabbit_stomp_client:recv(Client1),
    ?assertMatch(#stomp_frame{command = 'ERROR',
                              headers = #{<<"message">> := <<"access_refused">>}},
                 Frame),
    ?assertMatch({ok, _}, lookup_queue(SubQueue, Config)),
    ?assertMatch({ok, _}, lookup_queue(Bystander, Config)),
    ok.

%% auto-delete:false, so the queue outlives its consumer.
authz_subscribe(Client) ->
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE',
      [{<<"destination">>, ?AUTHZ_TOPIC_DESTINATION},
       {<<"durable">>, <<"true">>},
       {<<"auto-delete">>, <<"false">>},
       {<<"id">>, ?AUTHZ_SUBSCRIPTION_ID},
       {<<"receipt">>, <<"rcpt1">>}]),
    {ok, Client1, ReceiptHeaders, _} = stomp_receive(Client, 'RECEIPT'),
    ?assertEqual(<<"rcpt1">>, maps:get(<<"receipt-id">>, ReceiptHeaders)),
    Client1.

%% The queue name SUBSCRIBE derives, computed the way the processor does.
authz_subscription_queue(Config) ->
    QNameBin = rabbit_ct_broker_helpers:rpc(
                 Config, 0, rabbit_stomp_util, subscription_queue_name,
                 [?AUTHZ_TOPIC, ?AUTHZ_SUBSCRIPTION_ID,
                  #stomp_frame{headers = #{}}]),
    rabbit_misc:r(?config(rmq_vhost, Config), queue, QNameBin).

authz_bystander_queue(Config) ->
    rabbit_misc:r(?config(rmq_vhost, Config), queue, ?AUTHZ_BYSTANDER_QUEUE).

lookup_queue(QRes, Config) ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0, rabbit_amqqueue, lookup, [QRes]).

delete_queue_if_present(QRes, Config) ->
    case lookup_queue(QRes, Config) of
        {ok, _} ->
            rabbit_ct_broker_helpers:rpc(
              Config, 0, rabbit_amqqueue, delete_with,
              [QRes, false, false, <<"acting-user">>]);
        _ ->
            ok
    end.

subscribe_ack(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = ?QUEUE,
                                                    durable     = true,
                                                    auto_delete = true}),

    %% subscribe and wait for receipt
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION},
                            {<<"receipt">>,     <<"foo">>},
                            {<<"ack">>,         <<"client">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    %% send from amqp
    Method = #'basic.publish'{exchange = <<"">>, routing_key = ?QUEUE},

    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),

    {ok, _Client2, Headers, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    false = (Version == "1.2") xor is_map_key(?HEADER_ACK, Headers),

    MsgHeader = rabbit_stomp_util:msg_header_name(Version),
    AckValue  = maps:get(MsgHeader, Headers),
    AckHeader = rabbit_stomp_util:ack_header_name(Version),

    rabbit_stomp_client:send(Client, 'ACK', [{AckHeader, AckValue}]),
    #'basic.get_empty'{} =
        amqp_channel:call(Channel, #'basic.get'{queue = ?QUEUE}),
    ok.

%% A publisher (STOMP or, as here, AMQP) must not be able to override the
%% server-generated message-id/ack/subscription/redelivered headers a
%% STOMP consumer relies on to ack the right delivery.
publisher_cannot_forge_ack_headers(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = ?QUEUE,
                                                    durable     = true,
                                                    auto_delete = true}),

    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION},
                            {<<"id">>,          <<"forgery-test">>},
                            {<<"receipt">>,     <<"foo">>},
                            {<<"ack">>,         <<"client">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<"">>, routing_key = ?QUEUE},
    ForgedHeaders = [{<<"message-id">>, longstr, <<"forged-message-id">>},
                     {<<"ack">>, longstr, <<"forged-ack">>},
                     {<<"subscription">>, longstr, <<"forged-subscription">>},
                     {<<"redelivered">>, longstr, <<"forged-redelivered">>}],
    amqp_channel:call(Channel, Method,
                      #amqp_msg{props = #'P_basic'{headers = ForgedHeaders},
                                payload = <<"hello">>}),

    {ok, Client2, Headers, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    MsgHeader = rabbit_stomp_util:msg_header_name(Version),
    AckHeader = rabbit_stomp_util:ack_header_name(Version),
    RealAckValue = maps:get(MsgHeader, Headers),

    false = (RealAckValue == <<"forged-message-id">>),
    false = (RealAckValue == <<"forged-ack">>),
    <<"forgery-test">> = maps:get(?HEADER_SUBSCRIPTION, Headers),
    <<"false">> = maps:get(?HEADER_REDELIVERED, Headers),

    %% A syntactically valid ack token for a different session must be
    %% rejected rather than settling the real delivery.
    {ok, {ConsumerTag, _RealSessionId, DeliveryTag}} =
        rabbit_stomp_util:parse_message_id(RealAckValue),
    ForgedAckValue = iolist_to_binary(
                       [ConsumerTag, <<"@@wrong-session@@">>,
                        integer_to_binary(DeliveryTag)]),
    rabbit_stomp_client:send(Client2, 'ACK', [{AckHeader, ForgedAckValue}]),
    {ok, Client3, _, _} = stomp_receive(Client2, 'ERROR'),

    %% The real ack still works afterwards.
    rabbit_stomp_client:send(Client3, 'ACK', [{AckHeader, RealAckValue}]),
    #'basic.get_empty'{} =
        amqp_channel:call(Channel, #'basic.get'{queue = ?QUEUE}),
    ok.

ack_auto_delivery_errors(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel,
          #'queue.declare'{queue       = ?QUEUE,
                           durable     = true,
                           auto_delete = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"auto">>},
                            {<<"id">>, <<"auto">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<>>, routing_key = ?QUEUE},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),
    {ok, Client2, Headers, [<<"hello">>]} =
        stomp_receive(Client1, 'MESSAGE'),
    MessageId = maps:get(?HEADER_MESSAGE_ID, Headers),
    rabbit_stomp_client:send(
      Client2, 'ACK',
      [{rabbit_stomp_util:ack_header_name(Version), MessageId}]),
    {ok, Client3, ErrorHeaders, _} = stomp_receive(Client2, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),

    rabbit_stomp_client:send(
      Client3, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION},
                              {<<"receipt">>, <<"rcpt2">>},
                              {<<"id">>, <<"roundtrip">>}]),
    {ok, _Client4, _, _} = stomp_receive(Client3, 'RECEIPT'),
    ok.

reused_subscription_id_keeps_ack_mode(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?MULTIACK_QUEUE_A,
                                    durable = true}),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?MULTIACK_QUEUE_B,
                                    durable = true}),
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?MULTIACK_DESTINATION_B},
                            {<<"receipt">>, <<"rcpt1">>},
                            {<<"ack">>, <<"client-individual">>},
                            {<<"id">>, <<"sub-b">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),
    rabbit_stomp_client:send(
      Client1, 'SUBSCRIBE', [{<<"destination">>, ?MULTIACK_DESTINATION_A},
                             {<<"receipt">>, <<"rcpt2">>},
                             {<<"ack">>, <<"client-individual">>},
                             {<<"id">>, <<"reused">>}]),
    {ok, Client2, _, _} = stomp_receive(Client1, 'RECEIPT'),

    PublishB = #'basic.publish'{exchange = <<>>,
                                routing_key = ?MULTIACK_QUEUE_B},
    amqp_channel:call(Channel, PublishB,
                      #amqp_msg{props = #'P_basic'{}, payload = <<"one">>}),
    {ok, Client3, HeadersB, [<<"one">>]} =
        stomp_receive(Client2, 'MESSAGE'),
    PublishA = #'basic.publish'{exchange = <<>>,
                                routing_key = ?MULTIACK_QUEUE_A},
    amqp_channel:call(Channel, PublishA,
                      #amqp_msg{props = #'P_basic'{}, payload = <<"two">>}),
    {ok, Client4, HeadersA, [<<"two">>]} =
        stomp_receive(Client3, 'MESSAGE'),
    MessageHeader = rabbit_stomp_util:msg_header_name(Version),
    AckHeader = rabbit_stomp_util:ack_header_name(Version),
    AckValueB = maps:get(MessageHeader, HeadersB),
    AckValueA = maps:get(MessageHeader, HeadersA),

    ForgedAckValue = ack_value_with_consumer(AckValueB, AckValueA),
    rabbit_stomp_client:send(
      Client4, 'ACK', [{AckHeader, ForgedAckValue}]),
    {ok, Client5, ErrorHeaders, _} = stomp_receive(Client4, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),

    rabbit_stomp_client:send(
      Client5, 'UNSUBSCRIBE', [{<<"destination">>, ?MULTIACK_DESTINATION_A},
                                {<<"id">>, <<"reused">>},
                                {<<"receipt">>, <<"rcpt3">>}]),
    {ok, Client6, _, _} = stomp_receive(Client5, 'RECEIPT'),
    rabbit_stomp_client:send(
      Client6, 'SUBSCRIBE', [{<<"destination">>, ?MULTIACK_DESTINATION_A},
                              {<<"receipt">>, <<"rcpt4">>},
                              {<<"ack">>, <<"client">>},
                              {<<"id">>, <<"reused">>}]),
    {ok, Client7, _, _} = stomp_receive(Client6, 'RECEIPT'),

    rabbit_stomp_client:send(
      Client7, 'ACK', [{AckHeader, AckValueA}, {<<"receipt">>, <<"rcpt5">>}]),
    {ok, Client8, _, _} = stomp_receive(Client7, 'RECEIPT'),
    ok = await_queue_state(Config, ?MULTIACK_QUEUE_A, 0, 0, 1),
    ok = await_queue_state(Config, ?MULTIACK_QUEUE_B, 0, 1, 1),
    rabbit_stomp_client:send(
      Client8, 'ACK', [{AckHeader, AckValueB}, {<<"receipt">>, <<"rcpt6">>}]),
    {ok, Client9, _, _} = stomp_receive(Client8, 'RECEIPT'),
    ok = await_queue_state(Config, ?MULTIACK_QUEUE_B, 0, 0, 1),

    amqp_channel:call(Channel, PublishA,
                      #amqp_msg{props = #'P_basic'{}, payload = <<"three">>}),
    {ok, Client10, HeadersA1, [<<"three">>]} =
        stomp_receive(Client9, 'MESSAGE'),
    amqp_channel:call(Channel, PublishA,
                      #amqp_msg{props = #'P_basic'{}, payload = <<"four">>}),
    {ok, Client11, HeadersA2, [<<"four">>]} =
        stomp_receive(Client10, 'MESSAGE'),
    AckValueA1 = maps:get(MessageHeader, HeadersA1),
    AckValueA2 = maps:get(MessageHeader, HeadersA2),
    rabbit_stomp_client:send(
      Client11, 'ACK', [{AckHeader, AckValueA2}, {<<"receipt">>, <<"rcpt7">>}]),
    {ok, Client12, _, _} = stomp_receive(Client11, 'RECEIPT'),
    ok = await_queue_state(Config, ?MULTIACK_QUEUE_A, 0, 0, 1),
    rabbit_stomp_client:send(
      Client12, 'ACK', [{AckHeader, AckValueA1}]),
    {ok, _Client13, ErrorHeaders2, _} = stomp_receive(Client12, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders2)),
    ok.

send(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = ?QUEUE,
                                                    durable     = true,
                                                    auto_delete = true}),

    %% subscribe and wait for receipt
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION}, {<<"receipt">>, <<"foo">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    %% send from stomp
    rabbit_stomp_client:send(
      Client1, 'SEND', [{<<"destination">>, ?DESTINATION}], ["hello"]),

    {ok, _Client2, _, [<<"hello">>]} = stomp_receive(Client1, 'MESSAGE'),
    ok.

send_with_expiration_limit(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    #'queue.declare_ok'{queue = Queue} =
        amqp_channel:call(Channel, #'queue.declare'{exclusive = true}),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"/amq/queue/", Queue/binary>>},
                       {<<"expiration">>, <<"315360000000">>},
                       {<<"receipt">>, <<"expiry">>}], ["hello"]),
    stomp_receive_receipt(Client, <<"expiry">>),
    {#'basic.get_ok'{},
     #amqp_msg{props = #'P_basic'{expiration = <<"315360000000">>}, payload = <<"hello">>}} =
        amqp_channel:call(Channel, #'basic.get'{queue = Queue, no_ack = true}),
    ok.

send_with_invalid_expiration(Config) ->
    send_with_invalid_expiration(Config, []).

transaction_with_invalid_expiration(Config) ->
    send_with_invalid_expiration(Config, [{<<"transaction">>, <<"expiry">>}]).

send_with_invalid_expiration(Config, Transaction) ->
    Channel = ?config(amqp_channel, Config),
    Version = ?config(version, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    #'queue.declare_ok'{queue = Queue} =
        amqp_channel:call(Channel, #'queue.declare'{exclusive = true}),
    lists:foreach(
      fun({Expiration, Reason}) ->
              {ok, Client} = rabbit_stomp_client:connect(Version, Port),
              case Transaction of
                  [] -> ok;
                  _ ->
                      rabbit_stomp_client:send(Client, 'BEGIN', Transaction),
                      rabbit_stomp_client:send(
                        Client, 'SEND', [{<<"destination">>, <<"/amq/queue/", Queue/binary>>}
                                         | Transaction], ["valid"])
              end,
              Before = queue_churn(Config),
              rabbit_stomp_client:send(
                Client, 'SEND', [{<<"destination">>, <<"/queue/invalid-expiration-queue">>},
                                 {<<"reply-to">>, <<"/temp-queue/invalid-expiration-reply">>},
                                 {<<"expiration">>, Expiration},
                                 {<<"receipt">>, <<"send">>} | Transaction], ["hello"]),
              {ok, {Sock, Buffered}, Headers, Body} = stomp_receive(Client, 'ERROR'),
              ?assertEqual(<<"precondition_failed">>, maps:get(<<"message">>, Headers)),
              Error = iolist_to_binary(lists:reverse(Body)),
              ?assertNotEqual(nomatch, binary:match(
                                        Error, <<"invalid expiration '", Expiration/binary, "': ">>)),
              ?assertNotEqual(nomatch, binary:match(Error, Reason)),
              ?assertEqual([], Buffered),
              ?assertEqual({error, closed}, gen_tcp:recv(Sock, 0, 30_000)),
              ?assertEqual({0, 0}, queue_churn_since(Before, Config)),
              ?assertEqual(#'basic.get_empty'{},
                           amqp_channel:call(Channel, #'basic.get'{queue = Queue, no_ack = true}))
      end, [{<<"315360000001">>, <<"value_too_large">>},
            {<<"-1">>, <<"value_negative">>},
            {<<"abc">>, <<"no_integer">>},
            {<<"10abc">>, <<"leftover_string">>},
            {<<>>, <<"no_integer">>}]).

send_with_negative_priority(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue     = ?QUEUE,
                                                    durable   = true,
                                                    arguments = [{<<"x-max-priority">>, byte, 5}]}),
    [rabbit_stomp_client:send(
       Client, 'SEND', [{<<"destination">>, ?DESTINATION},
                        {<<"priority">>, integer_to_binary(P)}], [integer_to_list(P)])
     || P <- [-1, -1, -1, -1, -1, -1, -1, 2]],
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION}, {<<"receipt">>, <<"foo">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),
    {ok, Client2, _, [<<"2">>]} = stomp_receive(Client1, 'MESSAGE'),
    lists:foldl(fun(_, C) ->
                        {ok, C1, Hdrs, [<<"-1">>]} = stomp_receive(C, 'MESSAGE'),
                        ?assertEqual(<<"0">>, maps:get(<<"priority">>, Hdrs)),
                        C1
                end, Client2, lists:seq(1, 7)),
    #'queue.delete_ok'{} =
        amqp_channel:call(Channel, #'queue.delete'{queue = ?QUEUE}),
    ok.

send_with_negative_priority_to_amqp_1_0_consumer(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue = ?AMQP_1_0_QUEUE, durable = true}),
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"/amq/queue/", ?AMQP_1_0_QUEUE/binary>>},
                       {<<"priority">>, <<"-1">>},
                       {<<"receipt">>, <<"r">>}], ["hello"]),
    {ok, _, _, _} = stomp_receive(Client, 'RECEIPT'),

    {ok, _} = application:ensure_all_started(amqp10_client),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Connection} = amqp10_client:open_connection(
                         #{address => ?config(rmq_hostname, Config),
                           port => Port,
                           container_id => atom_to_binary(?FUNCTION_NAME),
                           sasl => {plain, <<"guest">>, <<"guest">>}}),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>,
                       <<"/queues/", ?AMQP_1_0_QUEUE/binary>>, settled),
    {ok, Msg} = amqp10_client:get_msg(Receiver, 30_000),
    ?assertEqual(<<"hello">>, amqp10_msg:body_bin(Msg)),
    ?assertEqual(0, amqp10_msg:header(priority, Msg)),
    ok = amqp10_client:close_connection(Connection).

send_body_larger_than_max_message_size_is_rejected(Config) ->
    Channel = ?config(amqp_channel, Config),
    Version = ?config(version, Config),
    StompPort = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_stomp),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = ?MAX_MSG_SIZE_QUEUE,
                                                    durable     = true,
                                                    auto_delete = true}),
    Original = rabbit_ct_broker_helpers:rpc(
                 Config, 0, persistent_term, get, [max_message_size]),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, persistent_term, put, [max_message_size, 1024]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, stop, [rabbitmq_stomp]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, start, [rabbitmq_stomp]),
    try
        {ok, Client} = rabbit_stomp_client:connect(Version, StompPort),
        LargeBody = binary:copy(<<"A">>, 2000),
        rabbit_stomp_client:send(
          Client, 'SEND', [{<<"destination">>, ?MAX_MSG_SIZE_DESTINATION}], [LargeBody]),
        {Sock, _} = Client,
        ?assertEqual({error, closed}, gen_tcp:recv(Sock, 0, 5000)),

        {ok, Client1} = rabbit_stomp_client:connect(Version, StompPort),
        rabbit_stomp_client:send(
          Client1, 'SUBSCRIBE', [{<<"destination">>, ?MAX_MSG_SIZE_DESTINATION},
                                 {<<"receipt">>, <<"max-message-size-sub">>}]),
        {ok, Client2, _, _} = stomp_receive(Client1, 'RECEIPT'),
        SmallBody = binary:copy(<<"A">>, 100),
        rabbit_stomp_client:send(
          Client2, 'SEND', [{<<"destination">>, ?MAX_MSG_SIZE_DESTINATION}], [SmallBody]),
        {ok, _Client3, _, [SmallBody]} = stomp_receive(Client2, 'MESSAGE'),
        ok
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, stop, [rabbitmq_stomp]),
        ok = rabbit_ct_broker_helpers:rpc(
               Config, 0, persistent_term, put, [max_message_size, Original]),
        ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, start, [rabbitmq_stomp])
    end.

delete_queue_subscribe(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = ?QUEUE,
                                                    durable     = true,
                                                    auto_delete = true}),
    #'queue.declare_ok'{} =
        amqp_channel:call(
          Channel, #'queue.declare'{queue   = ?UNSUBSCRIBE_QUEUE,
                                    durable = true}),

    %% subscribe and wait for receipt
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"destination">>, ?DESTINATION},
                            {<<"receipt">>, <<"bah">>},
                            {<<"ack">>, <<"client-individual">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),

    Method = #'basic.publish'{exchange = <<"">>, routing_key = ?QUEUE},
    amqp_channel:call(Channel, Method, #amqp_msg{props = #'P_basic'{},
                                                 payload = <<"hello">>}),
    {ok, Client2, MessageHeaders, [<<"hello">>]} =
        stomp_receive(Client1, 'MESSAGE'),
    AckHeader =
        {rabbit_stomp_util:ack_header_name(Version),
         maps:get(
           rabbit_stomp_util:msg_header_name(Version), MessageHeaders)},

    %% delete queue while subscribed
    #'queue.delete_ok'{} =
        amqp_channel:call(Channel, #'queue.delete'{queue = ?QUEUE}),

    {ok, Client3, Headers, _} = stomp_receive(Client2, 'ERROR'),

    ?DESTINATION = maps:get(<<"subscription">>, Headers),

    %% RabbitMQ keeps the session open after this server-cancel ERROR so an
    %% in-flight delivery can still be settled.
    rabbit_stomp_client:send(
      Client3, 'ACK', [AckHeader, {<<"receipt">>, <<"rcpt2">>}]),
    {ok, Client4, _, _} = stomp_receive(Client3, 'RECEIPT'),

    %% A broker round trip proves the late settlement did not close the shared
    %% AMQP channel after the ACK receipt was sent.
    rabbit_stomp_client:send(
      Client4, 'SUBSCRIBE', [{<<"destination">>, ?UNSUBSCRIBE_DESTINATION},
                             {<<"receipt">>, <<"rcpt3">>},
                             {<<"id">>, <<"roundtrip">>}]),
    {ok, _Client5, _, _} = stomp_receive(Client4, 'RECEIPT'),
    ok.

temp_destination_queue(Config) ->
    Channel = ?config(amqp_channel, Config),
    Client = ?config(stomp_client, Config),
    Version = ?config(version, Config),
    #'queue.declare_ok'{} =
        amqp_channel:call(Channel, #'queue.declare'{queue       = ?QUEUE,
                                                    durable     = true,
                                                    auto_delete = true}),
    rabbit_stomp_client:send( Client, 'SEND', [{<<"destination">>, ?DESTINATION},
                                               {<<"reply-to">>, <<"/temp-queue/foo">>}],
                                              ["ping"]),
    amqp_channel:call(Channel,#'basic.consume'{queue  = ?QUEUE, no_ack = true}),
    receive #'basic.consume_ok'{consumer_tag = _Tag} -> ok end,
    ReplyTo = receive {#'basic.deliver'{delivery_tag = _DTag},
             #'amqp_msg'{payload = <<"ping">>,
                         props   = #'P_basic'{reply_to = RT}}} -> RT
    end,
    ok = amqp_channel:call(Channel,
                           #'basic.publish'{routing_key = ReplyTo},
                           #amqp_msg{payload = <<"pong">>}),
    {ok, Client1, Headers, [<<"pong">>]} =
        stomp_receive(Client, 'MESSAGE'),
    MessageId = maps:get(?HEADER_MESSAGE_ID, Headers),
    rabbit_stomp_client:send(
      Client1, 'ACK',
      [{rabbit_stomp_util:ack_header_name(Version), MessageId}]),
    {ok, Client2, ErrorHeaders, _} = stomp_receive(Client1, 'ERROR'),
    ?assertEqual(<<"Message not found">>,
                 maps:get(<<"message">>, ErrorHeaders)),
    rabbit_stomp_client:send(
      Client2, 'SEND', [{<<"destination">>, ?DESTINATION},
                         {<<"receipt">>, <<"roundtrip">>}], ["still alive"]),
    {ok, _Client3, _, _} = stomp_receive(Client2, 'RECEIPT'),
    ok.

temp_destination_in_send(Config) ->
    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:send( Client, 'SEND', [{<<"destination">>, <<"/temp-queue/foo">>}],
                                              ["poing"]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    <<"Invalid destination">> = maps:get(<<"message">>, Hdrs),
    ok.

blank_destination_in_send(Config) ->
    Client = ?config(stomp_client, Config),
    rabbit_stomp_client:send( Client, 'SEND', [{<<"destination">>, <<"">>}],
                                              ["poing"]),
    {ok, _Client1, Hdrs, _} = stomp_receive(Client, 'ERROR'),
    <<"Invalid destination">> = maps:get(<<"message">>, Hdrs),
    ok.

stream_filtering(Config) ->
    Version = ?config(version, Config),
    Client = ?config(stomp_client, Config),
    Stream = <<(atom_to_binary(?FUNCTION_NAME))/binary, $-,
               (integer_to_binary(rand:uniform(10000)))/binary>>,
    %% subscription just to create the stream from STOMP
    SubDestination = <<"/topic/stream-queue-test">>,
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE',
      [{<<"destination">>, SubDestination},
       {<<"receipt">>, <<"foo">>},
       {<<"x-queue-name">>, Stream},
       {<<"x-queue-type">>, <<"stream">>},
       {?HEADER_X_STREAM_FILTER_SIZE_BYTES, <<"32">>},
       {<<"durable">>, <<"true">>},
       {<<"auto-delete">>, <<"false">>},
       {<<"id">>, <<"1234">>},
       {<<"prefetch-count">>, <<"1">>},
       {<<"ack">>, <<"client">>}]),
    {ok, Client1, _, _} = stomp_receive(Client, 'RECEIPT'),
    rabbit_stomp_client:send(
      Client1, 'UNSUBSCRIBE', [{<<"destination">>, SubDestination},
                               {<<"id">>, <<"1234">>},
                               {<<"receipt">>, <<"bar">>}]),
    {ok, Client2, _, _} = stomp_receive(Client1, 'RECEIPT'),

    %% we are going to publish several waves of messages with and without filter values.
    %% we will then create subscriptions with various filter options
    %% and make sure we receive only what we asked for and not all the messages.

    StreamDestination = <<"/amq/queue/", Stream/binary>>,
    %% logic to publish a wave of messages with or without a filter value
    WaveCount = 1000,
    Publish =
    fun(C, FilterValue) ->
            lists:foldl(fun(Seq, C0) ->
                                Headers0 = [{<<"destination">>, StreamDestination},
                                            {<<"receipt">>, integer_to_binary(Seq)}],
                                Headers = case FilterValue of
                                              undefined ->
                                                  Headers0;
                                              _ ->
                                                  [{<<"x-stream-filter-value">>, FilterValue}] ++ Headers0
                                          end,
                                rabbit_stomp_client:send(
                                  C0, 'SEND', Headers, ["hello"]),
                                {ok, C1, _, _} = stomp_receive(C0, 'RECEIPT'),
                                C1
                        end, C, lists:seq(1, WaveCount))
    end,
    %% publishing messages with the "apple" filter value
    Client3 = Publish(Client2, <<"apple">>),
    %% publishing messages with no filter value
    Client4 = Publish(Client3, undefined),
    %% publishing messages with the "orange" filter value
    Client5 = Publish(Client4, <<"orange">>),

    %% filtering on "apple"
    rabbit_stomp_client:send(
      Client5, 'SUBSCRIBE',
      [{<<"destination">>, StreamDestination},
       {<<"id">>, <<"0">>},
       {<<"ack">>, <<"client">>},
       {<<"prefetch-count">>, <<"1">>},
       {<<"x-stream-filter">>, <<"apple">>},
       {<<"x-stream-offset">>, <<"first">>}]),
    {Client6, AppleMessages} = stomp_receive_messages(Client5, Version),
    %% we should get less than all the waves combined
    ?assert(length(AppleMessages) < WaveCount * 3),
    %% client-side filtering
    AppleFilteredMessages =
    lists:filter(fun(H) ->
                         maps:get(<<"x-stream-filter-value">>, H, undefined) =:= <<"apple">>
                 end, AppleMessages),
    %% we should have only the "apple" messages
    ?assert(length(AppleFilteredMessages) =:= WaveCount),
    rabbit_stomp_client:send(
      Client6, 'UNSUBSCRIBE', [{<<"destination">>, StreamDestination},
                               {<<"id">>, <<"0">>},
                               {<<"receipt">>, <<"bar">>}]),
    {ok, Client7, _, _} = stomp_receive(Client6, 'RECEIPT'),

    %% filtering on "apple" and "orange"
    rabbit_stomp_client:send(
      Client7, 'SUBSCRIBE',
      [{<<"destination">>, StreamDestination},
       {<<"id">>, <<"0">>},
       {<<"ack">>, <<"client">>},
       {<<"prefetch-count">>, <<"1">>},
       {<<"x-stream-filter">>, <<"apple,orange">>},
       {<<"x-stream-offset">>, <<"first">>}]),
    {Client8, AppleOrangeMessages} = stomp_receive_messages(Client7, Version),
    %% we should get less than all the waves combined
    ?assert(length(AppleOrangeMessages) < WaveCount * 3),
    %% client-side filtering
    AppleOrangeFilteredMessages =
    lists:filter(fun(H) ->
                         maps:get(<<"x-stream-filter-value">>, H, undefined) =:= <<"apple">> orelse
                         maps:get(<<"x-stream-filter-value">>, H, undefined) =:= <<"orange">>
                 end, AppleOrangeMessages),
    %% we should have only the "apple" and "orange" messages
    ?assert(length(AppleOrangeFilteredMessages) =:= WaveCount * 2),
    rabbit_stomp_client:send(
      Client8, 'UNSUBSCRIBE', [{<<"destination">>, StreamDestination},
                                {<<"id">>, <<"0">>},
                                {<<"receipt">>, <<"bar">>}]),
    {ok, Client9, _, _} = stomp_receive(Client8, 'RECEIPT'),

    %% filtering on "apple" and messages without a filter value
    rabbit_stomp_client:send(
      Client9, 'SUBSCRIBE',
      [{<<"destination">>, StreamDestination},
       {<<"id">>, <<"0">>},
       {<<"ack">>, <<"client">>},
       {<<"prefetch-count">>, <<"1">>},
       {<<"x-stream-filter">>, <<"apple">>},
       {<<"x-stream-match-unfiltered">>, <<"true">>},
       {<<"x-stream-offset">>, <<"first">>}]),
    {Client10, AppleUnfilteredMessages} = stomp_receive_messages(Client9, Version),
    %% we should get less than all the waves combined
    ?assert(length(AppleUnfilteredMessages) < WaveCount * 3),
    %% client-side filtering
    AppleUnfilteredFilteredMessages =
    lists:filter(fun(H) ->
                         maps:get(<<"x-stream-filter-value">>, H, undefined) =:= <<"apple">> orelse
                         maps:get(<<"x-stream-filter-value">>, H, undefined) =:= undefined
                 end, AppleUnfilteredMessages),
    %% we should have only the "apple" messages and messages without a filter value
    ?assert(length(AppleUnfilteredFilteredMessages) =:= WaveCount * 2),
    rabbit_stomp_client:send(
      Client10, 'UNSUBSCRIBE', [{<<"destination">>, StreamDestination},
                               {<<"id">>, <<"0">>},
                               {<<"receipt">>, <<"bar">>}]),
    {ok, _, _, _} = stomp_receive(Client10, 'RECEIPT'),

    Channel = ?config(amqp_channel, Config),
    #'queue.delete_ok'{} = amqp_channel:call(Channel,
                                             #'queue.delete'{queue = Stream}),
    ok.

stomp_receive_messages(Client, Version) ->
    stomp_receive_messages(Client, [], Version).

stomp_receive_messages(Client, Acc, Version) ->
    try rabbit_stomp_client:recv(Client) of
        {#stomp_frame{command = 'MESSAGE',
                      headers = Headers}, Client1} ->
        MsgHeader = rabbit_stomp_util:msg_header_name(Version),
        AckValue  = maps:get(MsgHeader, Headers),
        AckHeader = rabbit_stomp_util:ack_header_name(Version),
        rabbit_stomp_client:send(Client1, 'ACK', [{AckHeader, AckValue}]),
        stomp_receive_messages(Client1, [Headers] ++ Acc, Version)
    catch
      error:{badmatch, {error, timeout}} ->
            {Client, Acc}
    end.

queue_send_uses_vhost_default_queue_type(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"quorum">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_send(Client, 'RECEIPT'),
              ?assertEqual([rabbit_quorum_queue], queue_types(Config, VHost))
      end).

vhost_default_queue_type_overrides_node_wide_one(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, set_env,
           [rabbit, default_queue_type, rabbit_quorum_queue]),
    try
        with_dqt_vhost(
          Config, ?FUNCTION_NAME, <<"classic">>,
          fun(Client, VHost) ->
                  {ok, _, _, _} = dqt_send(Client, 'RECEIPT'),
                  ?assertEqual([rabbit_classic_queue], queue_types(Config, VHost))
          end)
    after
        rabbit_ct_broker_helpers:rpc(
          Config, 0, application, unset_env, [rabbit, default_queue_type])
    end.

x_queue_type_header_overrides_vhost_default_queue_type(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"quorum">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_subscribe(
                                Client, [{<<"destination">>, <<"/queue/dqt-q">>},
                                         {<<"x-queue-type">>, <<"classic">>}]),
              ?assertEqual([rabbit_classic_queue], queue_types(Config, VHost))
      end).

transient_subscription_is_classic_with_quorum_default(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"quorum">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_subscribe(
                                Client, [{<<"destination">>, <<"/topic/dqt-t">>}]),
              ?assertEqual([rabbit_classic_queue], queue_types(Config, VHost))
      end).

durable_subscription_uses_vhost_default_queue_type(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"quorum">>,
      fun(Client, VHost) ->
              Headers = [{<<"destination">>, <<"/topic/dqt-t">>},
                         {<<"id">>, <<"dqt-sub">>},
                         {<<"durable">>, <<"true">>},
                         {<<"auto-delete">>, <<"false">>}],
              {ok, _, _, _} = dqt_subscribe(Client, Headers),
              {ok, _, _, _} = dqt_subscribe(
                                connect_to_vhost(Config, VHost), Headers),
              ?assertEqual([rabbit_quorum_queue], queue_types(Config, VHost))
      end).

redeclare_with_same_arguments_succeeds(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"quorum">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_send(Client, 'RECEIPT'),
              {ok, _, _, _} = dqt_send(connect_to_vhost(Config, VHost), 'RECEIPT'),
              ?assertEqual([rabbit_quorum_queue], queue_types(Config, VHost))
      end).

redeclare_after_vhost_default_queue_type_change_is_rejected(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_send(Client, 'RECEIPT'),
              ok = rabbit_ct_broker_helpers:update_vhost_metadata(
                     Config, VHost, #{default_queue_type => <<"quorum">>}),
              {ok, _, _, Body} = dqt_send(connect_to_vhost(Config, VHost), 'ERROR'),
              ?assertMatch({match, _},
                           re:run(iolist_to_binary(lists:reverse(Body)),
                                  "inequivalent arg 'x-queue-type'")),
              ?assertEqual([rabbit_classic_queue], queue_types(Config, VHost))
      end).

redeclare_queue_without_stored_queue_type(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              {new, _} = rabbit_ct_broker_helpers:rpc(
                           Config, 0, rabbit_amqqueue, declare,
                           [rabbit_misc:r(VHost, queue, <<"dqt-q">>),
                            true, false, [], none, <<"acting-user">>]),
              {ok, _, _, _} = dqt_send(Client, 'RECEIPT'),
              ?assertEqual([rabbit_classic_queue], queue_types(Config, VHost))
      end).

declare_with_invalid_argument_is_refused(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              rabbit_stomp_client:send(
                Client, 'SUBSCRIBE', [{<<"destination">>, <<"/queue/dqt-q">>},
                                      {<<"id">>, <<"0">>},
                                      {<<"x-expires">>, <<"-1">>},
                                      {<<"receipt">>, <<"r">>}]),
              {ok, _, Hdrs, _} = stomp_receive(Client, 'ERROR'),
              ?assertEqual(<<"precondition_failed">>, maps:get(<<"message">>, Hdrs)),
              ?assertEqual([], queue_types(Config, VHost))
      end).

topic_subscription_with_queue_type(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              [{ok, _, _, _} = dqt_subscribe(Client, [{<<"destination">>, <<"/topic/", Type/binary>>},
                                                      {<<"id">>, Type},
                                                      {<<"ack">>, <<"client">>},
                                                      {<<"prefetch-count">>, <<"10">>},
                                                      {<<"auto-delete">>, <<"false">>},
                                                      {<<"x-queue-type">>, Type}])
               || Type <- [<<"quorum">>, <<"stream">>]],
              ?assertEqual([rabbit_quorum_queue, rabbit_stream_queue],
                           lists:sort(queue_types(Config, VHost)))
      end).

malformed_durable_is_refused(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              Hdrs = dqt_subscribe_error(Client, [{<<"destination">>, <<"/queue/dqt-q">>},
                                                  {<<"durable">>, <<"maybe">>}]),
              ?assertEqual(<<"precondition_failed">>, maps:get(<<"message">>, Hdrs)),
              ?assertEqual([], queue_types(Config, VHost))
      end).

prefetch_count_above_limit_is_refused(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              Hdrs = dqt_subscribe_error(Client, [{<<"destination">>, <<"/queue/dqt-q">>},
                                                  {<<"ack">>, <<"client">>},
                                                  {<<"prefetch-count">>, <<"4001">>}]),
              ?assertEqual(<<"Invalid header">>, maps:get(<<"message">>, Hdrs)),
              ?assertEqual([], queue_types(Config, VHost)),

              Client1 = connect_to_vhost(Config, VHost),
              {ok, _, _, _} = dqt_subscribe(Client1, [{<<"id">>, <<"0">>},
                                                      {<<"destination">>, <<"/queue/dqt-q">>},
                                                      {<<"ack">>, <<"client">>},
                                                      {<<"prefetch-count">>, <<"4000">>}]),
              ?assertEqual(1, length(queue_types(Config, VHost)))
      end).

stream_subscription_with_auto_ack_creates_no_queue(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              Hdrs = dqt_subscribe_error(Client, [{<<"destination">>, <<"/topic/dqt-t">>},
                                                  {<<"ack">>, <<"auto">>},
                                                  {<<"prefetch-count">>, <<"10">>},
                                                  {<<"auto-delete">>, <<"false">>},
                                                  {<<"x-queue-type">>, <<"stream">>}]),
              ?assertEqual(<<"not_implemented">>, maps:get(<<"message">>, Hdrs)),
              ?assertEqual([], queue_types(Config, VHost))
      end).

failed_subscription_deletes_only_its_own_queue(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              Existing = rabbit_misc:r(VHost, queue, <<"existing-s">>),
              StreamArgs = [{<<"x-queue-type">>, longstr, <<"stream">>}],
              {new, _} = rabbit_ct_broker_helpers:rpc(
                           Config, 0, rabbit_amqqueue, declare,
                           [Existing, true, false, StreamArgs, none, <<"acting-user">>]),
              [dqt_subscribe_error(C, [{<<"destination">>, <<"/queue/", Name/binary>>},
                                       {<<"ack">>, <<"auto">>},
                                       {<<"x-queue-type">>, <<"stream">>}])
               || {C, Name} <- [{Client, <<"existing-s">>},
                                {connect_to_vhost(Config, VHost), <<"new-s">>}]],
              ?assertEqual([Existing],
                           rabbit_ct_broker_helpers:rpc(
                             Config, 0, rabbit_amqqueue, list_names, [VHost]))
      end).

failed_binding_deletes_new_queue(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              Hdrs = dqt_subscribe_error(Client, [{<<"destination">>, <<"/exchange/missing-x/key">>},
                                                  {<<"durable">>, <<"true">>},
                                                  {<<"auto-delete">>, <<"false">>},
                                                  {<<"exclusive">>, <<"false">>}]),
              ?assertEqual(<<"not_found">>, maps:get(<<"message">>, Hdrs)),
              ?assertEqual([], queue_types(Config, VHost))
      end).

malformed_auto_delete_is_ignored(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_subscribe(Client, [{<<"destination">>, <<"/queue/dqt-q">>},
                                                     {<<"id">>, <<"0">>},
                                                     {<<"auto-delete">>, <<"maybe">>}]),
              {ok, Q} = rabbit_ct_broker_helpers:rpc(
                          Config, 0, rabbit_amqqueue, lookup,
                          [rabbit_misc:r(VHost, queue, <<"dqt-q">>)]),
              ?assert(amqqueue:is_durable(Q)),
              ?assertNot(amqqueue:is_auto_delete(Q))
      end).

exclusive_queue_is_not_durable(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              send_with_headers(Client, <<"/queue/dqt-q">>,
                                [{<<"durable">>, <<"true">>},
                                 {<<"exclusive">>, <<"true">>},
                                 {<<"auto-delete">>, <<"false">>}]),
              ?assertEqual({false, true, false}, queue_properties(Config, VHost, <<"dqt-q">>))
      end).

exclusive_quorum_queue_is_durable_and_not_exclusive(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              send_with_headers(Client, <<"/queue/dqt-q">>,
                                [{<<"durable">>, <<"true">>},
                                 {<<"exclusive">>, <<"true">>},
                                 {<<"auto-delete">>, <<"false">>},
                                 {<<"x-queue-type">>, <<"quorum">>}]),
              ?assertEqual({true, false, false}, queue_properties(Config, VHost, <<"dqt-q">>))
      end).

declare_matches_amqp_0_9_1(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, 0, VHost),
              {ok, Ch} = amqp_connection:open_channel(Conn),
              Cases = [{[{<<"durable">>, <<"true">>}, {<<"exclusive">>, <<"true">>},
                         {<<"auto-delete">>, <<"false">>}],
                        {true, true, false}},
                       {[{<<"durable">>, <<"true">>}, {<<"exclusive">>, <<"true">>},
                         {<<"auto-delete">>, <<"true">>}],
                        {true, true, true}},
                       {[{<<"durable">>, <<"true">>}, {<<"exclusive">>, <<"false">>},
                         {<<"auto-delete">>, <<"false">>}],
                        {true, false, false}},
                       {[{<<"durable">>, <<"true">>}, {<<"exclusive">>, <<"false">>},
                         {<<"auto-delete">>, <<"true">>}],
                        {true, false, true}},
                       {[], {true, false, false}}],
              lists:foreach(
                fun({I, {Headers, {Durable, Exclusive, AutoDelete}}}) ->
                        Suffix = integer_to_binary(I),
                        StompName = <<"stomp-", Suffix/binary>>,
                        AmqpName = <<"amqp-", Suffix/binary>>,
                        send_with_headers(Client, <<"/queue/", StompName/binary>>, Headers),
                        #'queue.declare_ok'{} =
                            amqp_channel:call(Ch, #'queue.declare'{queue = AmqpName,
                                                                   durable = Durable,
                                                                   exclusive = Exclusive,
                                                                   auto_delete = AutoDelete}),
                        ?assertEqual({Headers, queue_properties(Config, VHost, AmqpName)},
                                     {Headers, queue_properties(Config, VHost, StompName)})
                end, lists:enumerate(Cases)),
              rabbit_ct_client_helpers:close_connection_and_channel(Conn, Ch)
      end).

declare_with_valid_expires_applies_it(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_subscribe(Client, [{<<"destination">>, <<"/queue/dqt-q">>},
                                                     {<<"id">>, <<"0">>},
                                                     {<<"x-expires">>, <<"600000">>}]),
              {ok, Q} = rabbit_ct_broker_helpers:rpc(
                          Config, 0, rabbit_amqqueue, lookup,
                          [rabbit_misc:r(VHost, queue, <<"dqt-q">>)]),
              ?assertEqual({long, 600000},
                           rabbit_misc:table_lookup(amqqueue:get_arguments(Q), <<"x-expires">>))
      end).

queue_limit_applies_to_new_queues_only(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              Churn0 = queue_churn(Config),
              {ok, _, _, _} = dqt_send(Client, 'RECEIPT'),
              ?assertEqual({1, 1}, queue_churn_since(Churn0, Config)),
              ok = rabbit_ct_broker_helpers:set_vhost_limit(Config, 0, VHost, max_queues, 1),
              Churn = queue_churn(Config),
              {ok, _, _, _} = dqt_send(connect_to_vhost(Config, VHost), 'RECEIPT'),
              ?assertEqual({1, 0}, queue_churn_since(Churn, Config)),
              {ok, _, Hdrs, _} = dqt_send(connect_to_vhost(Config, VHost),
                                          <<"/queue/dqt-q2">>, 'ERROR'),
              ?assertEqual(<<"precondition_failed">>, maps:get(<<"message">>, Hdrs)),
              ?assertEqual([rabbit_classic_queue], queue_types(Config, VHost))
      end).

existing_queue_of_disabled_type_is_usable(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              {ok, _, _, _} = dqt_send(Client, 'RECEIPT'),
              ok = rabbit_ct_broker_helpers:rpc(
                     Config, 0, application, set_env,
                     [rabbit, classic_queues_enabled, false]),
              try
                  {ok, _, _, _} = dqt_send(connect_to_vhost(Config, VHost), 'RECEIPT'),
                  {ok, _, Hdrs, _} = dqt_send(connect_to_vhost(Config, VHost),
                                              <<"/queue/dqt-q2">>, 'ERROR'),
                  ?assertEqual(<<"internal_error">>, maps:get(<<"message">>, Hdrs)),
                  ?assertEqual([rabbit_classic_queue], queue_types(Config, VHost))
              after
                  ok = rabbit_ct_broker_helpers:rpc(
                         Config, 0, application, unset_env,
                         [rabbit, classic_queues_enabled])
              end
      end).

temp_queue_is_classic_with_quorum_default(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"quorum">>,
      fun(Client, VHost) ->
              ok = temp_queue_send(Client),
              ?awaitMatch([rabbit_classic_queue], queue_types(Config, VHost), 10_000)
      end).

temp_queue_refused_at_queue_limit(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(Client, VHost) ->
              ok = rabbit_ct_broker_helpers:set_vhost_limit(Config, 0, VHost, max_queues, 0),
              ok = temp_queue_send(Client),
              {ok, _, Hdrs, _} = stomp_receive(Client, 'ERROR'),
              ?assertEqual(<<"precondition_failed">>, maps:get(<<"message">>, Hdrs)),
              ?assertEqual([], queue_types(Config, VHost))
      end).

temp_queue_uses_amq_gen_prefix(Config) ->
    with_dqt_vhost(
      Config, ?FUNCTION_NAME, <<"classic">>,
      fun(_, VHost) ->
              ok = rabbit_ct_broker_helpers:set_permissions(
                     Config, <<"guest">>, VHost, <<"^amq\\.gen-">>, <<".*">>, <<".*">>),
              ok = temp_queue_send(connect_to_vhost(Config, VHost)),
              ?awaitMatch([<<"amq.gen-", _/binary>>],
                          [N || #resource{name = N} <- rabbit_ct_broker_helpers:rpc(
                                                         Config, 0, rabbit_amqqueue,
                                                         list_names, [VHost])],
                          10_000)
      end).

with_dqt_vhost(Config, TestCase, DefaultQueueType, Fun) ->
    VHost = atom_to_binary(TestCase),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, rabbit_vhost, add,
           [VHost, #{default_queue_type => DefaultQueueType}, <<"acting-user">>]),
    ok = rabbit_ct_broker_helpers:set_permissions(
           Config, <<"guest">>, VHost, <<".*">>, <<".*">>, <<".*">>),
    try
        Fun(connect_to_vhost(Config, VHost), VHost)
    after
        rabbit_ct_broker_helpers:delete_vhost(Config, VHost)
    end.

connect_to_vhost(Config, VHost) ->
    StompPort = rabbit_ct_broker_helpers:get_node_config(
                  Config, 0, tcp_port_stomp),
    {ok, Client} = rabbit_stomp_client:connect(
                     ?config(version, Config), "guest", "guest", StompPort,
                     [{<<"host">>, VHost}]),
    Client.

dqt_send(Client, ExpectedCommand) ->
    dqt_send(Client, <<"/queue/dqt-q">>, ExpectedCommand).

dqt_send(Client, Destination, ExpectedCommand) ->
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, Destination},
                       {<<"receipt">>, <<"r">>}], ["hello"]),
    stomp_receive(Client, ExpectedCommand).

temp_queue_send(Client) ->
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, <<"/topic/dqt-t">>},
                       {<<"reply-to">>, <<"/temp-queue/r">>}], ["hello"]).

dqt_subscribe_error(Client, Headers) ->
    rabbit_stomp_client:send(Client, 'SUBSCRIBE', [{<<"id">>, <<"0">>} | Headers]),
    {ok, _, Hdrs, _} = stomp_receive(Client, 'ERROR', 30_000),
    Hdrs.

dqt_subscribe(Client, Headers) ->
    rabbit_stomp_client:send(
      Client, 'SUBSCRIBE', [{<<"receipt">>, <<"r">>} | Headers]),
    stomp_receive(Client, 'RECEIPT', 30_000).

send_with_headers(Client, Destination, Headers) ->
    rabbit_stomp_client:send(
      Client, 'SEND', [{<<"destination">>, Destination},
                       {<<"receipt">>, <<"r">>} | Headers], ["hello"]),
    {ok, _, _, _} = stomp_receive(Client, 'RECEIPT').

queue_properties(Config, VHost, Name) ->
    {ok, Q} = rabbit_ct_broker_helpers:rpc(
                Config, 0, rabbit_amqqueue, lookup, [rabbit_misc:r(VHost, queue, Name)]),
    {amqqueue:is_durable(Q),
     amqqueue:get_exclusive_owner(Q) =/= none,
     amqqueue:is_auto_delete(Q)}.

queue_churn(Config) ->
    Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    [Row] = rabbit_ct_broker_helpers:rpc(
              Config, 0, ets, lookup, [connection_churn_metrics, Node]),
    {element(6, Row), element(7, Row)}.

queue_churn_since({Declared0, Created0}, Config) ->
    {Declared, Created} = queue_churn(Config),
    {Declared - Declared0, Created - Created0}.

queue_types(Config, VHost) ->
    [rabbit_ct_broker_helpers:rpc(Config, 0, amqqueue, get_type, [Q])
     || Q <- rabbit_ct_broker_helpers:rpc(
               Config, 0, rabbit_amqqueue, list, [VHost])].

stomp_receive(Client, Command) ->
    stomp_receive(Client, Command, 1000).

stomp_receive(Client, Command, Timeout) ->
    {#stomp_frame{command     = Command,
                  headers     = Hdrs,
                  body_iolist_rev = Body},   Client1} =
    rabbit_stomp_client:recv(Client, Timeout),
    {ok, Client1, Hdrs, Body}.

stomp_receive_receipt(Client, ReceiptId) ->
    {ok, Client1, Hdrs, _} = stomp_receive(Client, 'RECEIPT'),
    ?assertEqual(ReceiptId, maps:get(<<"receipt-id">>, Hdrs)),
    Client1.

ack_value_with_consumer(ConsumerAckValue, DeliveryAckValue) ->
    {ok, {ConsumerTag, _ConsumerSession, _ConsumerDeliveryTag}} =
        rabbit_stomp_util:parse_message_id(ConsumerAckValue),
    {ok, {_DeliveryConsumerTag, SessionId, DeliveryTag}} =
        rabbit_stomp_util:parse_message_id(DeliveryAckValue),
    iolist_to_binary(
      [ConsumerTag, ?MESSAGE_ID_SEPARATOR, SessionId,
       ?MESSAGE_ID_SEPARATOR, integer_to_list(DeliveryTag)]).

await_queue_state(Config, Queue, Ready, Unacknowledged, Consumers) ->
    await_queue_state(Config, Queue, Ready, Unacknowledged, Consumers, 5_000).

await_queue_state(Config, Queue, Ready, Unacknowledged, Consumers, Timeout) ->
    VHost = ?config(rmq_vhost, Config),
    QName = rabbit_misc:r(VHost, queue, Queue),
    rabbit_ct_helpers:await_condition(
      fun() ->
              case rabbit_ct_broker_helpers:rpc(
                     Config, 0, rabbit_amqqueue, lookup, [QName]) of
                  {ok, Q} ->
                      Info = rabbit_ct_broker_helpers:rpc(
                               Config, 0, rabbit_amqqueue, info,
                               [Q, [messages_ready,
                                    messages_unacknowledged,
                                    consumers]]),
                      lists:sort(Info) =:=
                          lists:sort([{messages_ready, Ready},
                                      {messages_unacknowledged, Unacknowledged},
                                      {consumers, Consumers}]);
                  _ ->
                      false
              end
      end, Timeout).
