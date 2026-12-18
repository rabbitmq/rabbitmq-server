%% The contents of this file are subject to the Mozilla Public License
%% Version 2.0 (the "License"); you may not use this file except in
%% compliance with the License. You may obtain a copy of the License
%% at https://www.mozilla.org/en-US/MPL/2.0/
%%
%% Software distributed under the License is distributed on an "AS IS"
%% basis, WITHOUT WARRANTY OF ANY KIND, either express or implied. See
%% the License for the specific language governing rights and
%% limitations under the License.
%%
%% The Original Code is RabbitMQ.
%%
%% The Initial Developer of the Original Code is Pivotal Software, Inc.
%% Copyright (c) 2020-2025 Broadcom. All Rights Reserved.
%% The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_stream_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_stream/src/rabbit_stream_reader.hrl").
-include_lib("amqp10_common/include/amqp10_framing.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include_lib("rabbitmq_stream_common/include/rabbit_stream.hrl").

-include("rabbit_stream_metrics.hrl").
-include_lib("rabbitmq_stream/src/rabbit_stream_utils.hrl").

-compile(nowarn_export_all).
-compile(export_all).

-import(rabbit_stream_core, [frame/1]).
-import(rabbit_ct_broker_helpers, [rpc/5]).
-import(rabbit_ct_helpers, [await_condition/1]).

-define(WAIT, 5000).
-define(SUB_ENTRY_BATCH_VALIDATION_MAX, 200).
%% Below ?DEFAULT_INITIAL_FRAME_MAX, so a frame the default ceiling
%% would accept is rejected once this setting is applied.
-define(CUSTOM_INITIAL_FRAME_MAX, 4096).

all() ->
    [{group, single_node}, {group, single_node_1},
     {group, single_node_initial_frame_max}, {group, cluster}].

groups() ->
    [{single_node, [],
      [test_stream,
       test_stream_tls,
       test_publish_v2,
       sub_entry_batch_validation,
       sub_entry_batch_validation_fail_fast_partial_write,
       credit_accounting_after_sub_entry_batch_rejection,
       credit_accounting_ignores_publish_message_count,
       publish_v2_no_filter_value_to_unknown_publisher,
       test_super_stream_creation_deletion,
       test_gc_consumers,
       test_gc_publishers,
       test_update_secret,
       cannot_update_username_after_authenticated,
       cannot_use_another_authmechanism_when_updating_secret,
       cannot_change_authmechanism_during_authentication,
       update_secret_should_close_connection_if_wrong_secret,
       update_secret_should_close_connection_if_unauthorized_vhost,
       unauthenticated_client_rejected_tcp_connected,
       timeout_tcp_connected,
       unauthenticated_client_rejected_peer_properties_exchanged,
       timeout_peer_properties_exchanged,
       unauthenticated_client_rejected_authenticating,
       timeout_authenticating,
       timeout_close_sent,
       max_segment_size_bytes_validation,
       close_connection_on_consumer_update_timeout,
       set_filter_size,
       vhost_queue_limit,
       vhost_connection_limit,
       user_connection_limit,
       node_connection_limit,
       open_must_follow_tune,
       connection_registration,
       connection_should_be_closed_on_token_expiry,
       connection_should_be_closed_if_token_expired_at_open,
       connection_should_be_closed_if_token_expired_at_update_secret,
       should_receive_metadata_update_after_update_secret,
       store_offset_requires_read_access,
       metadata_requires_read_or_write_access,
       route_partitions_require_read_or_write_access,
       route_to_recent_history_exchange,
       offset_lag_calculation,
       test_super_stream_duplicate_partitions,
       authentication_error_should_close_with_delay,
       unauthorized_vhost_access_should_close_with_delay,
       vhost_access_check_uses_proxy_protocol_client_address,
       sasl_anonymous,
       test_publisher_with_too_long_reference_errors,
       test_consumer_with_too_long_reference_errors,
       declare_publisher_max_reached,
       subscribe_max_reached,
       subscribe_max_properties_exceeded,
       subscribe_unsubscribe_should_create_events,
       oversized_frame_rejected_pre_auth,
       oversized_frame_rejected_pre_auth_below_configured_ceiling,
       oversized_frame_rejected_post_auth,
       oversized_frame_rejected_after_tune_negotiation,
       frame_max_clamped_when_client_negotiates_higher,
       client_tune_response_with_zero_frame_max_is_unlimited,
       test_stream_test_utils,
       subscribe_v2_byte_credit_spans_chunks,
       subscribe_v2_resumes_below_half_window,
       subscribe_v2_overshoot_single_chunk,
       subscribe_v2_chunk_larger_than_window,
       subscribe_v2_filtered_chunks_cost_no_credit,
       credit_unit_mismatch_is_rejected,
       subscribe_v2_zero_credit,
       sac_subscription_with_partition_index_conflict_should_return_error,
       test_metadata_with_advertised_hints,
       test_connection_properties_with_advertised_hints,
       test_advertised_endpoint,
       test_resolve_offset_spec
      ]},
     %% Run `test_global_counters` on its own so the global metrics are
     %% initialised to 0 for each testcase
     {single_node_1, [], [test_global_counters]},
     {single_node_initial_frame_max, [],
      [oversized_frame_rejected_pre_auth_custom_initial_frame_max]},
     {cluster, [], [test_stream, test_stream_tls, test_metadata, java,
                    test_resolve_offset_spec, node_endpoints_fallback]}].

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config.

end_per_suite(Config) ->
    Config.

init_per_group(Group, Config)
  when Group == single_node orelse
       Group == single_node_1 orelse
       Group == single_node_initial_frame_max ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "single node groups do not exercise mixed versions"};
        false ->
            init_per_group1(Group, Config)
    end;
init_per_group(Group, Config) ->
    init_per_group1(Group, Config).

init_per_group1(Group, Config)
  when Group == single_node orelse Group == single_node_1 ->
    Config1 = rabbit_ct_helpers:set_config(
                Config, [{rmq_nodes_clustered, false},
                         {rabbitmq_ct_tls_verify, verify_none},
                         {rabbitmq_stream, verify_none}
                        ]),
    %% filtering feature flag disabled for the first test,
    %% then enabled in the end_per_testcase function
    ExtraSetupSteps =
        case Group of
            single_node ->
                [fun(StepConfig) ->
                    rabbit_ct_helpers:merge_app_env(StepConfig,
                                                    {rabbit,
                                                     [{forced_feature_flags_on_init,
                                                       [stream_queue,
                                                        stream_sac_coordinator_unblock_group,
                                                        stream_single_active_consumer]}]})
                 end];
            _ ->
                []
        end,
    rabbit_ct_helpers:run_setup_steps(
      Config1,
      [fun(StepConfig) ->
               rabbit_ct_helpers:merge_app_env(StepConfig,
                                               {rabbit,
                                                [{core_metrics_gc_interval,
                                                  1000}]})
       end,
       fun(StepConfig) ->
               rabbit_ct_helpers:merge_app_env(StepConfig,
                                               {rabbitmq_stream,
                                                [{connection_negotiation_step_timeout,
                                                  500}]})
       end]
      ++ ExtraSetupSteps
      ++ rabbit_ct_broker_helpers:setup_steps());
init_per_group1(single_node_initial_frame_max, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
                Config, [{rmq_nodes_clustered, false},
                         {rabbitmq_ct_tls_verify, verify_none},
                         {rabbitmq_stream, verify_none}
                        ]),
    rabbit_ct_helpers:run_setup_steps(
      Config1,
      [fun(StepConfig) ->
               rabbit_ct_helpers:merge_app_env(StepConfig,
                                               {rabbitmq_stream,
                                                [{initial_frame_max,
                                                  ?CUSTOM_INITIAL_FRAME_MAX}]})
       end]
      ++ rabbit_ct_broker_helpers:setup_steps());
init_per_group1(cluster = Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
                Config, [{rmq_nodes_clustered, true},
                         {rmq_nodes_count, 3},
                         {rmq_nodename_suffix, Group},
                         {tcp_ports_base},
                         {rabbitmq_ct_tls_verify, verify_none},
                         {find_crashes, false} %% we kill stream members in some tests
                        ]),
    rabbit_ct_helpers:run_setup_steps(
      Config1,
      [fun(StepConfig) ->
               rabbit_ct_helpers:merge_app_env(StepConfig,
                                               {aten,
                                                [{poll_interval,
                                                  1000}]})
       end]
      ++ rabbit_ct_broker_helpers:setup_steps());
init_per_group1(_, Config) ->
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_group(java, Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config);
end_per_group(_, Config) ->
    rabbit_ct_helpers:run_steps(Config,
                                rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(test_update_secret = TestCase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(cannot_update_username_after_authenticated = TestCase, Config) ->
  ok = rabbit_ct_broker_helpers:add_user(Config, <<"other">>),
  rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(update_secret_should_close_connection_if_unauthorized_vhost = TestCase,
                  Config) ->
  ok = rabbit_ct_broker_helpers:add_user(Config, <<"other">>),
  ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"other">>, <<"/">>),
  rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(close_connection_on_consumer_update_timeout = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config,
                                      0,
                                      application,
                                      set_env,
                                      [rabbitmq_stream, request_timeout, 2000]),
    rabbit_ct_helpers:testcase_started(Config, TestCase);
init_per_testcase(cannot_change_authmechanism_during_authentication = TestCase,
                  Config) ->
    {ok, Mechanisms} = rabbit_ct_broker_helpers:rpc(Config, 0, application,
                                                    get_env,
                                                    [rabbit, auth_mechanisms]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                      [rabbit, auth_mechanisms,
                                       ['RABBIT-CR-DEMO' | Mechanisms]]),
    rabbit_ct_helpers:testcase_started(
      rabbit_ct_helpers:set_config(Config, {auth_mechanisms, Mechanisms}),
      TestCase);
init_per_testcase(vhost_queue_limit = TestCase, Config) ->
    QueueCount = rabbit_ct_broker_helpers:rpc(Config,
                                              0,
                                              rabbit_amqqueue,
                                              count,
                                              [<<"/">>]),
    ok = rabbit_ct_broker_helpers:set_vhost_limit(Config, 0, <<"/">>, max_queues, QueueCount + 5),
    rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(vhost_connection_limit = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:set_vhost_limit(Config, 0, <<"/">>, max_connections, 2),
    rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(user_connection_limit = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:set_user_limits(Config, <<"guest">>, #{max_connections => 1}),
    rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(node_connection_limit = TestCase, Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_stream, max_connections, 0]),
    rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(store_offset_requires_read_access = TestCase, Config) ->
  ok = rabbit_ct_broker_helpers:add_user(Config, <<"test">>),
  rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(metadata_requires_read_or_write_access = TestCase, Config) ->
  ok = rabbit_ct_broker_helpers:add_user(Config, <<"test">>),
  rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(route_partitions_require_read_or_write_access = TestCase, Config) ->
  ok = rabbit_ct_broker_helpers:add_user(Config, <<"test">>),
  rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(unauthorized_vhost_access_should_close_with_delay = TestCase, Config) ->
  ok = rabbit_ct_broker_helpers:add_user(Config, <<"other">>),
  rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(vhost_access_check_uses_proxy_protocol_client_address = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:add_user(Config, <<"other">>),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"other">>, <<"/">>),
    ok = rpc(Config, 0, application, set_env, [rabbitmq_stream, proxy_protocol, true]),
    ok = rpc(Config, 0, meck, new, [rabbit_auth_backend_internal, [no_link, passthrough]]),
    rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(sub_entry_batch_validation = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config,
                                      0,
                                      application,
                                      set_env,
                                      [rabbitmq_stream,
                                       max_uncompressed_sub_entry_batch_size,
                                       ?SUB_ENTRY_BATCH_VALIDATION_MAX]),
    rabbit_ct_helpers:testcase_started(Config, TestCase);

init_per_testcase(java = TestCase, Config) ->
    %% Some 4.2.x releases collect stream metadata with a closure that fails
    %% with `badfun` on other versions, see rabbitmq/rabbitmq-server#17333.
    case rabbit_ct_broker_helpers:is_feature_flag_supported(
           Config, 'rabbitmq_4.3.0') of
        true ->
            rabbit_ct_helpers:testcase_started(Config, TestCase);
        false ->
            {skip, "4.2.x nodes leave nodes of other versions out of stream metadata"}
    end;

init_per_testcase(TestCase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, TestCase).

end_per_testcase(test_update_secret = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:change_password(Config, <<"guest">>, <<"guest">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);

end_per_testcase(cannot_update_username_after_authenticated = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:delete_user(Config, <<"other">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);

end_per_testcase(update_secret_should_close_connection_if_unauthorized_vhost = TestCase,
                 Config) ->
    ok = rabbit_ct_broker_helpers:delete_user(Config, <<"other">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);

end_per_testcase(close_connection_on_consumer_update_timeout = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config,
                                      0,
                                      application,
                                      set_env,
                                      [rabbitmq_stream, request_timeout, 60000]),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(cannot_change_authmechanism_during_authentication = TestCase,
                 Config) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, set_env,
           [rabbit, auth_mechanisms,
            rabbit_ct_helpers:get_config(Config, auth_mechanisms)]),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(vhost_queue_limit = TestCase, Config) ->
    _ = rabbit_ct_broker_helpers:rpc(Config,
                                     0,
                                     rabbit_vhost_limit,
                                     clear,
                                     [<<"/">>, <<"guest">>]),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);

end_per_testcase(vhost_connection_limit = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:clear_vhost_limit(Config, 0, <<"/">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(user_connection_limit = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:clear_user_limits(Config, <<"guest">>, max_connections),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(node_connection_limit = TestCase, Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env, [rabbitmq_stream, max_connections, infinity]),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(store_offset_requires_read_access = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:delete_user(Config, <<"test">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(metadata_requires_read_or_write_access = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:delete_user(Config, <<"test">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(route_partitions_require_read_or_write_access = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:delete_user(Config, <<"test">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(unauthorized_vhost_access_should_close_with_delay = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:delete_user(Config, <<"other">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(vhost_access_check_uses_proxy_protocol_client_address = TestCase, Config) ->
    ok = rpc(Config, 0, meck, unload, [rabbit_auth_backend_internal]),
    ok = rpc(Config, 0, application, set_env, [rabbitmq_stream, proxy_protocol, false]),
    ok = rabbit_ct_broker_helpers:delete_user(Config, <<"other">>),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(TestCase, Config)
  when TestCase =:= test_metadata_with_advertised_hints orelse
       TestCase =:= test_connection_properties_with_advertised_hints orelse
       TestCase =:= test_advertised_endpoint ->
    lists:foreach(fun(K) ->
                          ok = rpc(Config, 0,
                                   application,
                                   set_env,
                                   [rabbitmq_stream, K, undefined])
                  end, [?K_AD_HOST, ?K_AD_PORT,
                        ?K_AD_TLS_HOST, ?K_AD_TLS_PORT]),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(sub_entry_batch_validation = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config,
                                      0,
                                      application,
                                      set_env,
                                      [rabbitmq_stream,
                                       max_uncompressed_sub_entry_batch_size,
                                       67_108_864]),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);

end_per_testcase(TestCase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, TestCase).

test_global_counters(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    test_server(gen_tcp, Stream, Config),
    ?assertEqual(#{publishers => 0,
                   consumers => 0,
                   messages_confirmed_total => 2,
                   messages_received_confirm_total => 2,
                   messages_received_total => 2,
                   messages_routed_total => 0,
                   messages_unroutable_dropped_total => 0,
                   messages_unroutable_returned_total => 0,
                   stream_error_access_refused_total => 0,
                   stream_error_authentication_failure_total => 0,
                   stream_error_frame_too_large_total => 0,
                   stream_error_internal_error_total => 0,
                   stream_error_precondition_failed_total => 0,
                   stream_error_publisher_does_not_exist_total => 0,
                   stream_error_sasl_authentication_failure_loopback_total => 0,
                   stream_error_sasl_challenge_total => 0,
                   stream_error_sasl_error_total => 0,
                   stream_error_sasl_mechanism_not_supported_total => 0,
                   stream_error_stream_already_exists_total => 0,
                   stream_error_stream_does_not_exist_total => 0,
                   stream_error_stream_not_available_total => 1,
                   stream_error_subscription_id_already_exists_total => 0,
                   stream_error_subscription_id_does_not_exist_total => 0,
                   stream_error_unknown_frame_total => 0,
                   stream_error_vhost_access_failure_total => 0},
                 get_global_counters(Config)),
    ok.

test_stream(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    test_server(gen_tcp, Stream, Config),
    ok.

sasl_anonymous(Config) ->
    Port = get_port(gen_tcp, Config),
    Opts = get_opts(gen_tcp),
    {ok, S} = gen_tcp:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(gen_tcp, S, C0),
    C2 = sasl_handshake(gen_tcp, S, C1),
    C3 = test_anonymous_sasl_authenticate(gen_tcp, S, C2),
    _C = tune(gen_tcp, S, C3).

test_update_secret(Config) ->
    Transport = gen_tcp,
    {S, C0} = connect_and_authenticate(Transport, Config),
    rabbit_ct_broker_helpers:change_password(Config, <<"guest">>, <<"password">>),
    C1 = expect_successful_authentication(
           try_authenticate(Transport, S, C0, <<"PLAIN">>, <<"guest">>, <<"password">>)),
    _C2 = test_close(Transport, S, C1),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

cannot_update_username_after_authenticated(Config) ->
    {S, C0} = connect_and_authenticate(gen_tcp, Config),
    _C1 = expect_unsuccessful_authentication(
            try_authenticate(gen_tcp, S, C0, <<"PLAIN">>, <<"other">>, <<"other">>),
            ?RESPONSE_SASL_CANNOT_CHANGE_USERNAME),
    closed = wait_for_socket_close(gen_tcp, S, 10),
    ok.

cannot_use_another_authmechanism_when_updating_secret(Config) ->
    {S, C0} = connect_and_authenticate(gen_tcp, Config),
    _C1 = expect_unsuccessful_authentication(
            try_authenticate(gen_tcp, S, C0, <<"EXTERNAL">>, <<"guest">>, <<"new_password">>),
            ?RESPONSE_SASL_CANNOT_CHANGE_MECHANISM),
    closed = wait_for_socket_close(gen_tcp, S, 10),
    ok.

cannot_change_authmechanism_during_authentication(Config) ->
    T = gen_tcp,
    StartCrDemo =
        fun() ->
                {ok, S} = T:connect("localhost", get_port(T, Config), get_opts(T)),
                C1 = test_peer_properties(T, S, rabbit_stream_core:init(0)),
                ok = T:send(S, request(sasl_handshake)),
                {{response, _, {sasl_handshake, ?RESPONSE_CODE_OK, _}}, C2} =
                    receive_commands(T, S, C1),
                {Challenge, C3} = sasl_authenticate(T, S, C2,
                                                    <<"RABBIT-CR-DEMO">>, <<"guest">>),
                ?assertMatch({response, 2,
                              {sasl_authenticate, ?RESPONSE_SASL_CHALLENGE, _}},
                             Challenge),
                {S, C3}
        end,
    {S1, C1} = StartCrDemo(),
    _ = expect_unsuccessful_authentication(
          try_authenticate(T, S1, C1, <<"PLAIN">>, <<"guest">>, <<"guest">>),
          ?RESPONSE_SASL_CANNOT_CHANGE_MECHANISM),
    closed = wait_for_socket_close(T, S1, 10),
    {S2, C2} = StartCrDemo(),
    C3 = expect_successful_authentication(
           sasl_authenticate(T, S2, C2, <<"RABBIT-CR-DEMO">>,
                             <<"My password is guest">>)),
    C4 = tune(T, S2, C3),
    {ok, _} = stream_test_utils:close(S2, C4),
    closed = wait_for_socket_close(T, S2, 10),
    ok.

update_secret_should_close_connection_if_wrong_secret(Config) ->
    Transport = gen_tcp,
    {S, C0} = connect_and_authenticate(Transport, Config),
    Pwd = rand_bin(),
    _C1 = expect_unsuccessful_authentication(
            try_authenticate(Transport, S, C0, <<"PLAIN">>, <<"guest">>, Pwd),
            ?RESPONSE_AUTHENTICATION_FAILURE),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

update_secret_should_close_connection_if_unauthorized_vhost(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    Username = <<"other">>,
    C2 = test_authenticate(T, S, C1, Username),
    %% This call avoids emitting a `permission_deleted` event,
    %% which closes the connection.
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_db_user, clear_user_permissions,
                                      [Username, <<"/">>]),
    _C3 = expect_unsuccessful_authentication(
            try_authenticate(gen_tcp, S, C2, <<"PLAIN">>, Username, Username),
            ?RESPONSE_VHOST_ACCESS_FAILURE),
    closed = wait_for_socket_close(T, S, 10),
    ok.

test_stream_tls(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    test_server(ssl, Stream, Config),
    ok.

test_publish_v2(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} =
        Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_exchange_command_versions(Transport, S, C2),
    C4 = test_create_stream(Transport, S, Stream, C3),
    PublisherId = 42,
    C5 = test_declare_publisher(Transport, S, PublisherId, Stream, C4),
    Body = <<"hello">>,
    C6 = test_publish_confirm(Transport, S, publish_v2, PublisherId, Body,
                              publish_confirm, C5),
    C7 = test_publish_confirm(Transport, S, publish_v2, PublisherId, Body,
                              publish_confirm, C6),
    SubscriptionId = 42,
    C8 = test_subscribe(Transport, S, SubscriptionId, Stream,
                        #{<<"filter.0">> => <<"foo">>},
                        ?RESPONSE_CODE_OK,
                        C7),
    C9 = test_deliver_v2(Transport, S, SubscriptionId, 0, Body, C8),
    C9b = test_deliver_v2(Transport, S, SubscriptionId, 1, Body, C9),

    C10 = test_unsubscribe(Transport, S, SubscriptionId, C9b),

    C11 = test_delete_stream(Transport, S, Stream, C10),
    _C12 = test_close(Transport, S, C11),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

%% Covers the checks in rabbit_stream_utils:write_messages/8 for compressed
%% sub-entry batches, and that the configured limit takes effect.
sub_entry_batch_validation(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_create_stream(Transport, S, Stream, C2),
    PublisherId = 1,
    C4 = test_declare_publisher(Transport, S, PublisherId, Stream, C3),

    Max = ?SUB_ENTRY_BATCH_VALIDATION_MAX,
    #{stream_error_precondition_failed_total := PreconditionFailedBefore} =
        get_global_counters(Config),

    %% declared size at the limit: accepted
    C5 = publish_sub_batch_expect(Transport, S, PublisherId, 1,
                                  sub_batch(1, 1, 1, Max, <<"compressed">>),
                                  publish_confirm, C4),
    %% declared size just above the limit: rejected
    C6 = publish_sub_batch_expect(Transport, S, PublisherId, 2,
                                  sub_batch(2, 1, 1, Max + 1, <<"compressed">>),
                                  publish_error, C5),
    %% no records declared: rejected
    C7 = publish_sub_batch_expect(Transport, S, PublisherId, 3,
                                  sub_batch(3, 1, 0, 40, <<"compressed">>),
                                  publish_error, C6),
    %% more records than the uncompressed size can hold: rejected
    C8 = publish_sub_batch_expect(Transport, S, PublisherId, 4,
                                  sub_batch(4, 1, 100, 10, <<"compressed">>),
                                  publish_error, C7),
    %% unknown compression type: rejected
    C9 = publish_sub_batch_expect(Transport, S, PublisherId, 5,
                                  sub_batch(5, 5, 1, 40, <<"compressed">>),
                                  publish_error, C8),
    %% empty payload declaring uncompressed bytes: rejected
    C10 = publish_sub_batch_expect(Transport, S, PublisherId, 6,
                                   sub_batch(6, 1, 1, 40, <<>>),
                                   publish_error, C9),
    %% no ratio limit: a high compression ratio within the size limit is accepted
    C11 = publish_sub_batch_expect(Transport, S, PublisherId, 7,
                                   sub_batch(7, 4, Max div 4, Max, <<"tiny">>),
                                   publish_confirm, C10),

    ExpectedPreconditionFailed = PreconditionFailedBefore + 5,
    ?awaitMatch(#{stream_error_precondition_failed_total := ExpectedPreconditionFailed},
               get_global_counters(Config), ?WAIT),

    C12 = test_delete_stream(Transport, S, Stream, C11),
    _C13 = test_close(Transport, S, C12),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

%% once a sub-entry batch fails validation, the rest of the publish frame
%% is rejected as well, instead of validating and writing the remaining
%% entries independently. This avoids a gap in the publishing ID sequence.
sub_entry_batch_validation_fail_fast_partial_write(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_create_stream(Transport, S, Stream, C2),
    PublisherId = 1,
    C4 = test_declare_publisher(Transport, S, PublisherId, Stream, C3),

    Body = <<"hello">>,
    BodySize = byte_size(Body),
    Valid1 = <<1:64, 0:1, BodySize:31, Body:BodySize/binary>>,
    Invalid = sub_batch(2, 1, 1, 67_108_865, <<"compressed">>),
    Valid2 = <<3:64, 0:1, BodySize:31, Body:BodySize/binary>>,

    PublishFrame = frame({publish, PublisherId, 3, [Valid1, Invalid, Valid2]}),
    ok = Transport:send(S, PublishFrame),

    {Cmd1, C5} = receive_commands(Transport, S, C4),
    ?assertMatch({publish_error, PublisherId,
                 ?RESPONSE_CODE_PRECONDITION_FAILED, [2, 3]}, Cmd1),

    {Cmd2, C6} = receive_commands(Transport, S, C5),
    ?assertMatch({publish_confirm, PublisherId, [1]}, Cmd2),

    C7 = test_delete_stream(Transport, S, Stream, C6),
    _C8 = test_close(Transport, S, C7),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

%% Credits must be debited only for entries that are
%% actually written, not for the whole frame's declared MessageCount.
%% Credits are returned by osiris_written events, one per entry actually
%% written; a rejected entry never generates one, so debiting for it too
%% would permanently leak credit and eventually block the connection.
%%
%% A single oversized frame, entirely rejected (the first invalid entry
%% rejects the rest too), exceeds the default initial_credits (50000) if
%% every entry were wrongly debited -- that would block the connection and
%% the follow-up request below would time out.
credit_accounting_after_sub_entry_batch_rejection(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_create_stream(Transport, S, Stream, C2),
    PublisherId = 1,
    C4 = test_declare_publisher(Transport, S, PublisherId, Stream, C3),

    Invalid = sub_batch(0, 0, 0, 0, <<>>),
    FillerCount = 50_000,
    Filler = binary:copy(<<0:64, 0:1, 0:31>>, FillerCount),
    MessageCount = 1 + FillerCount,
    PublishFrame = frame({publish, PublisherId, MessageCount, [Invalid, Filler]}),
    ok = Transport:send(S, PublishFrame),

    %% the response itself is a large frame (one 8-byte ID per rejected
    %% entry): the shared receive_commands/3 helper only retries 10 times
    %% waiting for a full frame, which is not always enough here
    {Cmd, C5} = receive_large_command(Transport, S, C4),
    {publish_error, PublisherId, RespCode, RejectedIds} = Cmd,
    ?assertEqual(?RESPONSE_CODE_PRECONDITION_FAILED, RespCode),
    ?assertEqual(MessageCount, length(RejectedIds)),

    C6 = test_declare_publisher(Transport, S, 2, Stream, C5),

    C7 = test_delete_stream(Transport, S, Stream, C6),
    _C8 = test_close(Transport, S, C7),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

credit_accounting_ignores_publish_message_count(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_create_stream(Transport, S, Stream, C2),
    PublisherId = 1,
    C4 = test_declare_publisher(Transport, S, PublisherId, Stream, C3),
    Credits = connection_credits(Config, S),

    C5 = lists:foldl(
           fun({PublishingId, MessageCount}, C) ->
                   Entry = <<PublishingId:64, 0:1, 5:31, "hello">>,
                   ok = Transport:send(S, frame({publish, PublisherId,
                                                 MessageCount, [Entry]})),
                   {Cmd, CNext} = receive_commands(Transport, S, C),
                   ?assertEqual({publish_confirm, PublisherId, [PublishingId]},
                                Cmd),
                   ?assertEqual(Credits, connection_credits(Config, S)),
                   CNext
           end, C4, [{1, 0}, {2, 10}]),

    C6 = test_delete_stream(Transport, S, Stream, C5),
    _C7 = test_close(Transport, S, C6),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

connection_credits(Config, Socket) ->
    {ok, {_, LocalPort}} = inet:sockname(Socket),
    rpc(Config, 0, ?MODULE, connection_credits_on_node, [LocalPort]).

connection_credits_on_node(PeerPort) ->
    [Credits] = [atomics:get(Ref, 1)
                 || Pid <- rabbit_stream:list(<<"/">>),
                    {_, Data} <- [sys:get_state(Pid)],
                    #stream_connection{peer_port = P, credits = Ref}
                        <- tuple_to_list(Data),
                    P =:= PeerPort],
    Credits.

%% A publish_v2 frame with no filter value, addressed to an
%% unknown publisher ID, used to crash the reader (function_clause) instead
%% of returning a publish_error.
publish_v2_no_filter_value_to_unknown_publisher(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),

    UnknownPublisherId = 99,
    Body = <<"hello">>,
    BodySize = byte_size(Body),
    Messages = [<<1:64, -1:16/signed, 0:1, BodySize:31, Body:BodySize/binary>>],
    PublishFrame = frame({publish_v2, UnknownPublisherId, 1, Messages}),
    ok = Transport:send(S, PublishFrame),

    {Cmd, C3} = receive_commands(Transport, S, C2),
    ?assertMatch({publish_error, UnknownPublisherId,
                 ?RESPONSE_CODE_PUBLISHER_DOES_NOT_EXIST, [1]}, Cmd),

    %% the connection is still alive: a subsequent request gets a normal response
    C4 = test_create_stream(Transport, S, Stream, C3),
    C5 = test_delete_stream(Transport, S, Stream, C4, false),
    _C6 = test_close(Transport, S, C5),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

subscribe_v2_byte_credit_spans_chunks(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PubId = 1,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PubId),
    Body = <<"hello">>,
    ChunkCost = chunk_cost(Body),
    {ok, C3} = publish_one_chunk_per_message(S, C2, PubId, lists:duplicate(10, Body)),

    SubId = 1,
    Credit = 3 * ChunkCost + 1,
    {ok, C4} = stream_test_utils:subscribe_v2(S, C3, Stream, SubId, Credit,
                                              #{}, first),

    C8 = lists:foldl(fun(_, CAcc) ->
                             {{deliver_v2, SubId, _, _}, CNext} =
                                 receive_commands(S, CAcc),
                             CNext
                     end, C4, lists:seq(1, 4)),
    C9 = assert_no_deliver(gen_tcp, S, C8, 500),

    {ok, C10} = stream_test_utils:unsubscribe(S, C9, SubId),
    {ok, C11} = stream_test_utils:delete_publisher(S, C10, PubId),
    {ok, C12} = stream_test_utils:delete_stream(S, C11, Stream),
    {ok, _} = stream_test_utils:close(S, C12),
    ok.

subscribe_v2_resumes_below_half_window(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PubId = 1,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PubId),
    Body = <<"hello">>,
    ChunkCost = chunk_cost(Body),
    {ok, C3} = publish_one_chunk_per_message(S, C2, PubId, [Body]),

    {ok, ConsumerSocket, ConsumerC0} = stream_test_utils:connect(Config, 0),
    SubId = 1,
    {ok, ConsumerC1} = stream_test_utils:subscribe_v2(
                            ConsumerSocket, ConsumerC0, Stream, SubId,
                            ChunkCost + 1, #{}, first),
    {{deliver_v2, SubId, _, Chunk}, ConsumerC2} =
        receive_commands(ConsumerSocket, ConsumerC1),
    ?assertEqual(ChunkCost, byte_size(Chunk)),
    ConsumerC3 = assert_no_deliver(gen_tcp, ConsumerSocket, ConsumerC2, 500),

    Message = publish_message(2, Body),
    {ok, _, C4} = stream_test_utils:publish_entries(S, C3, PubId, 1, [Message]),
    {{deliver_v2, SubId, _, _}, ConsumerC4} =
        receive_commands(ConsumerSocket, ConsumerC3),

    {ok, ConsumerC5} = stream_test_utils:unsubscribe(ConsumerSocket, ConsumerC4, SubId),
    {ok, _} = stream_test_utils:close(ConsumerSocket, ConsumerC5),
    {ok, C5} = stream_test_utils:delete_publisher(S, C4, PubId),
    {ok, C6} = stream_test_utils:delete_stream(S, C5, Stream),
    {ok, _} = stream_test_utils:close(S, C6),
    ok.

subscribe_v2_overshoot_single_chunk(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PubId = 1,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PubId),
    Body = <<"hello">>,
    ChunkCost = chunk_cost(Body),
    {ok, C3} = publish_one_chunk_per_message(S, C2, PubId, lists:duplicate(3, Body)),

    SubId = 1,
    {ok, C4} = stream_test_utils:subscribe_v2(S, C3, Stream, SubId, 1, #{}, first),

    {{deliver_v2, SubId, _, _}, C5} = receive_commands(S, C4),
    C6 = assert_no_deliver(gen_tcp, S, C5, 500),

    ok = stream_test_utils:credit_v2(S, SubId, ChunkCost),
    {{deliver_v2, SubId, _, _}, C7} = receive_commands(S, C6),
    C8 = assert_no_deliver(gen_tcp, S, C7, 500),

    {ok, C9} = stream_test_utils:unsubscribe(S, C8, SubId),
    {ok, C10} = stream_test_utils:delete_publisher(S, C9, PubId),
    {ok, C11} = stream_test_utils:delete_stream(S, C10, Stream),
    {ok, _} = stream_test_utils:close(S, C11),
    ok.

subscribe_v2_chunk_larger_than_window(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PubId = 1,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PubId),
    Body = binary:copy(<<"a">>, 10240),
    {ok, C3} = stream_test_utils:publish(S, C2, PubId, 1, [Body]),

    SubId = 1,
    {ok, C4} = stream_test_utils:subscribe_v2(S, C3, Stream, SubId, 100, #{}, first),

    {{deliver_v2, SubId, _, Chunk}, C5} = receive_commands(S, C4),
    ?assert(byte_size(Chunk) > 10240),

    {ok, C6} = stream_test_utils:unsubscribe(S, C5, SubId),
    {ok, C7} = stream_test_utils:delete_publisher(S, C6, PubId),
    {ok, C8} = stream_test_utils:delete_stream(S, C7, Stream),
    {ok, _} = stream_test_utils:close(S, C8),
    ok.

subscribe_v2_filtered_chunks_cost_no_credit(Config) ->
    FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
    Port = get_stream_port(Config),
    ConnectionName = FunctionName,
    {ok, S, C0} = stream_test_utils:connect_pp(Port,
                                               #{<<"connection_name">> => ConnectionName}),
    Stream = FunctionName,
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PubId = 1,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PubId),

    NonMatchingBody = <<"non-matching-payload">>,
    MatchingBody = <<"hello">>,
    NonMatchingCount = 5,
    C3 = lists:foldl(fun(Seq, CAcc) ->
                             publish_filtered(gen_tcp, S, PubId, Seq, <<"bar">>,
                                              NonMatchingBody, CAcc)
                     end, C2, lists:seq(1, NonMatchingCount)),
    C4 = publish_filtered(gen_tcp, S, PubId, NonMatchingCount + 1, <<"foo">>,
                          MatchingBody, C3),

    ChunkCost = chunk_cost(MatchingBody),
    Window = ChunkCost + 10,
    SubId = 1,
    {ok, C5} = stream_test_utils:subscribe_v2(S, C4, Stream, SubId, Window,
                                              #{<<"filter.0">> => <<"foo">>},
                                              first),

    {{deliver_v2, SubId, _, _}, C6} = receive_commands(S, C5),
    C7 = assert_no_deliver(gen_tcp, S, C6, 500),

    ?assertEqual(Window - ChunkCost, consumer_credits(Config, ConnectionName)),

    {ok, C8} = stream_test_utils:unsubscribe(S, C7, SubId),
    {ok, C9} = stream_test_utils:delete_publisher(S, C8, PubId),
    {ok, C10} = stream_test_utils:delete_stream(S, C9, Stream),
    {ok, _} = stream_test_utils:close(S, C10),
    ok.

credit_unit_mismatch_is_rejected(Config) ->
    FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
    Port = get_stream_port(Config),
    ConnectionName = FunctionName,
    {ok, S, C0} = stream_test_utils:connect_pp(Port,
                                               #{<<"connection_name">> => ConnectionName}),
    Stream = FunctionName,
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),

    SubId = 1,
    InitialCredit = 1000,
    {ok, C2} = stream_test_utils:subscribe_v2(S, C1, Stream, SubId,
                                              InitialCredit, #{}, first),
    ok = stream_test_utils:credit(S, SubId, 500),
    {Cmd1, C3} = receive_commands(S, C2),
    %% the credit response carries no correlation ID on the wire, so it is
    %% always parsed back with a fake ID of 0
    ?assertMatch({response, 0,
                  {credit, ?RESPONSE_CODE_PRECONDITION_FAILED, SubId}}, Cmd1),
    C4 = assert_no_deliver(gen_tcp, S, C3, 500),
    ?assertEqual(InitialCredit, consumer_credits(Config, ConnectionName)),
    {ok, C5} = stream_test_utils:unsubscribe(S, C4, SubId),

    SubId2 = 2,
    {ok, C6} = stream_test_utils:subscribe(S, C5, Stream, SubId2, InitialCredit),
    ok = stream_test_utils:credit_v2(S, SubId2, 500),
    {Cmd2, C7} = receive_commands(S, C6),
    ?assertMatch({response, 0,
                  {credit, ?RESPONSE_CODE_PRECONDITION_FAILED, SubId2}}, Cmd2),
    C8 = assert_no_deliver(gen_tcp, S, C7, 500),
    ?assertEqual(InitialCredit, consumer_credits(Config, ConnectionName)),
    {ok, C9} = stream_test_utils:unsubscribe(S, C8, SubId2),

    {ok, C10} = stream_test_utils:delete_stream(S, C9, Stream),
    {ok, _} = stream_test_utils:close(S, C10),
    ok.

subscribe_v2_zero_credit(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PubId = 1,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PubId),
    Body = <<"hello">>,
    {ok, C3} = stream_test_utils:publish(S, C2, PubId, 1, [Body]),

    SubId = 1,
    {ok, C4} = stream_test_utils:subscribe_v2(S, C3, Stream, SubId, 0, #{}, first),
    C5 = assert_no_deliver(gen_tcp, S, C4, 500),

    ChunkCost = chunk_cost(Body),
    ok = stream_test_utils:credit_v2(S, SubId, ChunkCost),
    {{deliver_v2, SubId, _, _}, C6} = receive_commands(S, C5),

    {ok, C7} = stream_test_utils:unsubscribe(S, C6, SubId),
    {ok, C8} = stream_test_utils:delete_publisher(S, C7, PubId),
    {ok, C9} = stream_test_utils:delete_stream(S, C8, Stream),
    {ok, _} = stream_test_utils:close(S, C9),
    ok.

%% --------------------------------------------------------------
%% helpers
%% --------------------------------------------------------------

%% The stream protocol and the broker never interpret message bodies, so
%% these helpers use a raw, unencoded entry rather than an AMQP 1.0 one.
%%
%% One chunk holding a single message costs 48 bytes (chunk header) plus the
%% stored entry size: a 4-byte entry header (1-bit flag, 31-bit body length)
%% plus the body. The publishing ID sent in a `publish` frame is a
%% client-assigned correlation ID used only for confirms, it is not part of
%% the stored entry and does not add to this cost.
chunk_cost(Body) ->
    ChunkHeaderSize = 48,
    ChunkHeaderSize + entry_cost(Body).

entry_cost(Body) ->
    4 + byte_size(Body).

%% Wire-format message for a `publish` frame: publishing ID (correlation ID
%% for confirms) followed by the entry that ends up stored in the chunk.
publish_message(PublishingId, Body) ->
    BodySize = byte_size(Body),
    <<PublishingId:64, 0:1, BodySize:31, Body:BodySize/binary>>.

%% Publishing one message per call, waiting for its confirm before the next,
%% guarantees each message lands in its own chunk.
publish_one_chunk_per_message(S, C0, PublisherId, Bodies) ->
    Sequences = lists:seq(1, length(Bodies)),
    lists:foldl(fun({Seq, Body}, {ok, CAcc}) ->
                        Message = publish_message(Seq, Body),
                        {ok, _SeqIds, CNext} =
                            stream_test_utils:publish_entries(S, CAcc, PublisherId, 1, [Message]),
                        {ok, CNext}
                end, {ok, C0}, lists:zip(Sequences, Bodies)).

publish_filtered(Transport, S, PublisherId, Sequence, FilterValue, Body, C0) ->
    BodySize = byte_size(Body),
    FilterValueSize = byte_size(FilterValue),
    Message = <<Sequence:64, FilterValueSize:16, FilterValue:FilterValueSize/binary,
               0:1, BodySize:31, Body:BodySize/binary>>,
    PublishFrame = frame({publish_v2, PublisherId, 1, [Message]}),
    ok = Transport:send(S, PublishFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({publish_confirm, PublisherId, [Sequence]}, Cmd),
    C.

%% Asserts nothing arrives within Timeout: no pending parsed command and no
%% new data on the socket.
assert_no_deliver(Transport, S, C0, Timeout) ->
    case rabbit_stream_core:next_command(C0) of
        empty ->
            case Transport:recv(S, 0, Timeout) of
                {error, timeout} ->
                    C0;
                {ok, Data} ->
                    C1 = rabbit_stream_core:incoming_data(Data, C0),
                    {Cmds, _} = rabbit_stream_core:all_commands(C1),
                    ct:fail("expected no data, got ~tp", [Cmds])
            end;
        {Cmd, _} ->
            ct:fail("expected no command, got ~tp", [Cmd])
    end.

consumer_credits(Config, ConnectionName) ->
    [[{credits, Credits}]] = rpc(Config, 0, ?MODULE,
                                 list_consumer_info, [ConnectionName, [credits]]),
    Credits.

publish_sub_batch_expect(Transport, S, PublisherId, Sequence, Entry, ExpectedCommand, C0) ->
    PublishFrame = frame({publish, PublisherId, 1, [Entry]}),
    ok = Transport:send(S, PublishFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    case ExpectedCommand of
        publish_confirm ->
            ?assertMatch({publish_confirm, PublisherId, [Sequence]}, Cmd);
        publish_error ->
            ?assertMatch({publish_error, PublisherId,
                         ?RESPONSE_CODE_PRECONDITION_FAILED, [Sequence]}, Cmd)
    end,
    C.

sub_batch(PublishingId, CompressionType, MessageCount, UncompressedSize, Batch) ->
    BatchSize = byte_size(Batch),
    <<PublishingId:64, 1:1, CompressionType:3, 0:4, MessageCount:16,
      UncompressedSize:32, BatchSize:32, Batch:BatchSize/binary>>.

receive_large_command(Transport, S, C0) ->
    receive_large_command(Transport, S, C0, 1000).

receive_large_command(_Transport, _S, C0, 0) ->
    rabbit_stream_core:next_command(C0);
receive_large_command(Transport, S, C0, N) ->
    case rabbit_stream_core:next_command(C0) of
        empty ->
            {ok, Data} = Transport:recv(S, 0, 5000),
            C1 = rabbit_stream_core:incoming_data(Data, C0),
            receive_large_command(Transport, S, C1, N - 1);
        Res ->
            Res
    end.

test_super_stream_creation_deletion(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    C2 = test_authenticate(T, S, C1),

    Ss = atom_to_binary(?FUNCTION_NAME, utf8),
    Partitions = [unicode:characters_to_binary([Ss, <<"-">>, integer_to_binary(N)]) || N <- lists:seq(0, 2)],
    Bks = [integer_to_binary(N) || N <- lists:seq(0, 2)],
    SsCreationFrame = request({create_super_stream, Ss, Partitions, Bks, #{}}),
    ok = T:send(S, SsCreationFrame),
    {Cmd1, C3} = receive_commands(T, S, C2),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_OK}},
                 Cmd1),

    PartitionsFrame = request({partitions, Ss}),
    ok = T:send(S, PartitionsFrame),
    {Cmd2, C4} = receive_commands(T, S, C3),
    ?assertMatch({response, 1, {partitions, ?RESPONSE_CODE_OK, Partitions}},
                 Cmd2),
    C5 = lists:foldl(fun(Rk, CAcc) ->
         RouteFrame = request({route, Rk, Ss}),
         ok = T:send(S, RouteFrame),
         {Command, CAccNext} = receive_commands(T, S, CAcc),
         ?assertMatch({response, 1, {route, ?RESPONSE_CODE_OK, _}}, Command),
         {response, 1, {route, ?RESPONSE_CODE_OK, [P]}} = Command,
         ?assertEqual(unicode:characters_to_binary([Ss, <<"-">>, Rk]), P),
         CAccNext
     end, C4, Bks),

    SsDeletionFrame = request({delete_super_stream, Ss}),
    ok = T:send(S, SsDeletionFrame),
    {Cmd3, C6} = receive_commands(T, S, C5),
    ?assertMatch({response, 1, {delete_super_stream, ?RESPONSE_CODE_OK}},
                 Cmd3),

    ok = T:send(S, PartitionsFrame),
    {Cmd4, C7} = receive_commands(T, S, C6),
    ?assertMatch({response, 1, {partitions, ?RESPONSE_CODE_STREAM_DOES_NOT_EXIST, []}},
                 Cmd4),

    %% not the same number of partitions and binding keys
    SsCreationBadFrame = request({create_super_stream, Ss,
                                  [<<"s1">>, <<"s2">>], [<<"bk1">>], #{}}),
    ok = T:send(S, SsCreationBadFrame),
    {Cmd5, C8} = receive_commands(T, S, C7),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_PRECONDITION_FAILED}},
                 Cmd5),

    SsCreationBadArgsFrame = request({create_super_stream, Ss, Partitions, Bks,
                                      #{<<"max-age">> => <<"7days">>}}),
    ok = T:send(S, SsCreationBadArgsFrame),
    {Cmd6, C9} = receive_commands(T, S, C8),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_PRECONDITION_FAILED}},
                 Cmd6),

    test_close(T, S, C9),
    closed = wait_for_socket_close(T, S, 10),
    ok.

test_super_stream_duplicate_partitions(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    C2 = test_authenticate(T, S, C1),

    Ss = atom_to_binary(?FUNCTION_NAME, utf8),
    Partitions = [<<"same-name">>, <<"same-name">>],
    SsCreationFrame = request({create_super_stream, Ss, Partitions, [<<"1">>, <<"2">>], #{}}),
    ok = T:send(S, SsCreationFrame),
    {Cmd1, C3} = receive_commands(T, S, C2),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_PRECONDITION_FAILED}},
                 Cmd1),

    test_close(T, S, C3),
    closed = wait_for_socket_close(T, S, 10),
    ok.

test_metadata(Config) ->
    Transports = [gen_tcp, ssl],
    FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
    lists:foreach(
      fun(Transport) ->
              TransportBin = atom_to_binary(Transport, utf8),
              Stream = <<FunctionName/binary, <<"_">>/binary, TransportBin/binary>>,
              Port = get_port(Transport, Config),
              Opts = get_opts(Transport),
              FirstNode = get_node_name(Config, 0),
              NodeInMaintenance = get_node_name(Config, 1),
              {ok, S} = Transport:connect("localhost", Port, Opts),
              C0 = rabbit_stream_core:init(0),
              C1 = test_peer_properties(Transport, S, C0),
              C2 = test_authenticate(Transport, S, C1),
              C3 = test_create_stream(Transport, S, Stream, C2),
              GetStreamNodes =
              fun(CIn) ->
                      MetadataFrame = request({metadata, [Stream]}),
                      ok = Transport:send(S, MetadataFrame),
                      {CmdMetadata, COut} = receive_commands(Transport, S, CIn),
                      {response, 1,
                       {metadata, _Nodes, #{Stream := {Leader = {_H, _P}, Replicas}}}} =
                      CmdMetadata,
                      {[Leader | Replicas], COut}
              end,
              AwaitMembers =
              fun AwaitMembers(_CIn, ExpectedCount, 0) ->
                      ct:fail("Expected ~b stream members but condition "
                              "did not materialize", [ExpectedCount]);
                  AwaitMembers(CIn, ExpectedCount, Retries) ->
                      {Nodes, COut} = GetStreamNodes(CIn),
                      case length(Nodes) of
                          ExpectedCount -> COut;
                          _ ->
                              timer:sleep(50),
                              AwaitMembers(COut, ExpectedCount, Retries - 1)
                      end
              end,

              C4 = AwaitMembers(C3, 3, 200),

              rpc(Config, NodeInMaintenance, rabbit_maintenance, drain, []),

              IsBeingDrained =
              fun() ->
                      rpc(Config, FirstNode,
                          rabbit_maintenance, is_being_drained_consistent_read,
                          [NodeInMaintenance])
              end,
              await_condition(fun() -> IsBeingDrained() end),

              C5 = AwaitMembers(C4, 2, 200),

              rpc(Config, NodeInMaintenance, rabbit_maintenance, revive, []),

              await_condition(fun() -> IsBeingDrained() =:= false end),

              C6 = AwaitMembers(C5, 3, 200),

              DeleteStreamFrame = request({delete_stream, Stream}),
              ok = Transport:send(S, DeleteStreamFrame),
              {CmdDelete, C7} = receive_commands(Transport, S, C6),
              ?assertMatch({response, 1, {delete_stream, ?RESPONSE_CODE_OK}},
                           CmdDelete),
              _C8 = test_close(Transport, S, C7),
              closed = wait_for_socket_close(Transport, S, 10)
      end, Transports),

    ok.

%% Forces the fallback path of rabbit_stream_utils:node_endpoints/3 by
%% passing a function name no peer exports, so every node answers `undef`
%% and is resolved through host/0, tls_host/0, port/0 and tls_port/0. This
%% stands in for talking to a peer that predates advertised_endpoint/1,
%% without needing a mixed-version cluster.
node_endpoints_fallback(Config) ->
    Nodes = [get_node_name(Config, N) || N <- lists:seq(0, 2)],
    lists:foreach(
      fun(Transport) ->
              Endpoints = rpc(Config, 0, rabbit_stream_utils, node_endpoints,
                              [Nodes, Transport]),
              FallbackEndpoints = rpc(Config, 0, rabbit_stream_utils,
                                      node_endpoints,
                                      [Nodes, Transport,
                                       no_such_endpoint_function]),
              ?assertEqual(Endpoints, FallbackEndpoints),
              ?assertEqual(lists:sort(Nodes), lists:sort(maps:keys(Endpoints))),
              maps:foreach(fun(_Node, {Host, Port}) ->
                                   ?assert(is_binary(Host)),
                                   ?assert(is_integer(Port))
                           end, Endpoints)
      end, [tcp, ssl]),
    ok.

test_gc_consumers(Config) ->
    Pid = spawn(fun() -> ok end),
    rabbit_ct_broker_helpers:rpc(Config,
                                 0,
                                 rabbit_stream_metrics,
                                 consumer_created,
                                 [Pid,
                                  #resource{name = <<"test">>,
                                            kind = queue,
                                            virtual_host = <<"/">>},
                                  0,
                                  chunks,
                                  10,
                                  0,
                                  0,
                                  0,
                                  true,
                                  #{},
                                  <<"guest">>]),
    ?awaitMatch(0, consumer_count(Config), ?WAIT),
    ok.

test_gc_publishers(Config) ->
    Pid = spawn(fun() -> ok end),
    rabbit_ct_broker_helpers:rpc(Config,
                                 0,
                                 rabbit_stream_metrics,
                                 publisher_created,
                                 [Pid,
                                  #resource{name = <<"test">>,
                                            kind = queue,
                                            virtual_host = <<"/">>},
                                  0,
                                  <<"ref">>]),
    ?awaitMatch(0, publisher_count(Config), ?WAIT),
    ok.

unauthenticated_client_rejected_tcp_connected(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    ?assertEqual(ok, gen_tcp:send(S, <<"invalid data">>)),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

oversized_frame_rejected_pre_auth(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    FrameMax = rpc(Config, 0, application, get_env,
                   [rabbitmq_stream, frame_max, ?DEFAULT_FRAME_MAX]),
    OversizedSize = FrameMax + 1000,
    Header = <<OversizedSize:32>>,
    ?assertEqual(ok, gen_tcp:send(S, Header)),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

%% Before a successful `open`, the pre-auth ceiling governs frames, not
%% the configured frame_max. This size sits between the two, so only the
%% tighter ceiling rejects it.
oversized_frame_rejected_pre_auth_below_configured_ceiling(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    FrameMax = rpc(Config, 0, application, get_env,
                   [rabbitmq_stream, frame_max, ?DEFAULT_FRAME_MAX]),
    PreAuthFrameMax = rpc(Config, 0, application, get_env,
                          [rabbitmq_stream, initial_frame_max,
                           ?DEFAULT_INITIAL_FRAME_MAX]),
    ?assert(PreAuthFrameMax < FrameMax),
    OversizedSize = PreAuthFrameMax + 1000,
    ?assert(OversizedSize < FrameMax),
    Header = <<OversizedSize:32>>,
    ?assertEqual(ok, gen_tcp:send(S, Header)),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

%% A frame under the default ceiling but over the configured, lower
%% `initial_frame_max` is rejected, so the setting is honoured.
oversized_frame_rejected_pre_auth_custom_initial_frame_max(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    FrameMax = rpc(Config, 0, application, get_env,
                   [rabbitmq_stream, frame_max, ?DEFAULT_FRAME_MAX]),
    PreAuthFrameMax = rpc(Config, 0, application, get_env,
                          [rabbitmq_stream, initial_frame_max,
                           ?DEFAULT_INITIAL_FRAME_MAX]),
    ?assertEqual(?CUSTOM_INITIAL_FRAME_MAX, PreAuthFrameMax),
    OversizedSize = PreAuthFrameMax + 1000,
    %% The default ceiling would accept this size; only the configured,
    %% lower value rejects it.
    ?assert(OversizedSize < ?DEFAULT_INITIAL_FRAME_MAX),
    ?assert(OversizedSize < FrameMax),
    Header = <<OversizedSize:32>>,
    ?assertEqual(ok, gen_tcp:send(S, Header)),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

oversized_frame_rejected_post_auth(Config) ->
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    FrameMax = rpc(Config, 0, application, get_env,
                   [rabbitmq_stream, frame_max, ?DEFAULT_FRAME_MAX]),
    OversizedSize = FrameMax + 1000,
    Header = <<OversizedSize:32>>,
    ?assertEqual(ok, gen_tcp:send(S, Header)),
    {Cmd, _C3} = receive_commands(Transport, S, C2),
    ?assertMatch({request, _, {close, ?RESPONSE_CODE_FRAME_TOO_LARGE, _}}, Cmd),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

%% Verifies that after the client negotiates a smaller frame_max via
%% TUNE, the server enforces the negotiated value and not just the
%% configured ceiling.
oversized_frame_rejected_after_tune_negotiation(Config) ->
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = sasl_handshake(Transport, S, C1),
    C3 = test_plain_sasl_authenticate(Transport, S, C2, <<"guest">>),
    {{tune, ServerFrameMax, _}, C4} = receive_commands(Transport, S, C3),
    NegotiatedFrameMax = 4096,
    ?assert(NegotiatedFrameMax < ServerFrameMax),
    TuneResponse =
        frame({response, 0, {tune, NegotiatedFrameMax, 0}}),
    ok = Transport:send(S, TuneResponse),
    OpenFrame = request(3, {open, <<"/">>}),
    ok = Transport:send(S, OpenFrame),
    {{response, 3, {open, ?RESPONSE_CODE_OK, _}}, C5} =
        receive_commands(Transport, S, C4),
    %% The size sits between the negotiated and configured limits,
    %% so only a parser that honours the negotiated value catches it.
    OversizedSize = NegotiatedFrameMax + 1000,
    ?assert(OversizedSize < ServerFrameMax),
    Header = <<OversizedSize:32>>,
    ?assertEqual(ok, Transport:send(S, Header)),
    {Cmd, _C6} = receive_commands(Transport, S, C5),
    ?assertMatch({request, _, {close, ?RESPONSE_CODE_FRAME_TOO_LARGE, _}}, Cmd),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

%% Verifies that a client requesting a frame_max larger than what the
%% server advertised in TUNE is clamped to the configured ceiling.
frame_max_clamped_when_client_negotiates_higher(Config) ->
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = sasl_handshake(Transport, S, C1),
    C3 = test_plain_sasl_authenticate(Transport, S, C2, <<"guest">>),
    {{tune, ServerFrameMax, _}, C4} = receive_commands(Transport, S, C3),
    %% A compliant client must not negotiate above the server's
    %% advertised value; this one does, to exercise the clamp.
    MisbehavingFrameMax = ServerFrameMax + 1_000_000,
    TuneResponse =
        frame({response, 0, {tune, MisbehavingFrameMax, 0}}),
    ok = Transport:send(S, TuneResponse),
    OpenFrame = request(3, {open, <<"/">>}),
    ok = Transport:send(S, OpenFrame),
    {{response, 3, {open, ?RESPONSE_CODE_OK, _}}, C5} =
        receive_commands(Transport, S, C4),
    %% A frame between the advertised and the requested value must
    %% still be rejected, proving the server clamped to its ceiling.
    OversizedSize = ServerFrameMax + 1000,
    ?assert(OversizedSize < MisbehavingFrameMax),
    Header = <<OversizedSize:32>>,
    ?assertEqual(ok, Transport:send(S, Header)),
    {Cmd, _C6} = receive_commands(Transport, S, C5),
    ?assertMatch({request, _, {close, ?RESPONSE_CODE_FRAME_TOO_LARGE, _}}, Cmd),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

%% The stream protocol TUNE exchange follows the AMQP 0-9-1 convention
%% where 0 means "no limit". A client that echoes FrameMax = 0 back to
%% the server must not cause the server to clamp its parser to a
%% 0-byte ceiling; the configured value must apply instead.
client_tune_response_with_zero_frame_max_is_unlimited(Config) ->
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = sasl_handshake(Transport, S, C1),
    C3 = test_plain_sasl_authenticate(Transport, S, C2, <<"guest">>),
    {{tune, _ServerFrameMax, _}, C4} = receive_commands(Transport, S, C3),
    TuneResponse = frame({response, 0, {tune, 0, 0}}),
    ok = Transport:send(S, TuneResponse),
    OpenFrame = request(3, {open, <<"/">>}),
    ok = Transport:send(S, OpenFrame),
    %% If the server naively used min(0, Configured) = 0 for its
    %% parser ceiling, the open frame itself would be rejected and
    %% the server would send a close request instead of the expected
    %% open response.
    {Cmd, _C5} = receive_commands(Transport, S, C4),
    ?assertMatch({response, 3, {open, ?RESPONSE_CODE_OK, _}}, Cmd),
    gen_tcp:close(S).

timeout_tcp_connected(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

unauthenticated_client_rejected_peer_properties_exchanged(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    C0 = rabbit_stream_core:init(0),
    test_peer_properties(gen_tcp, S, C0),
    ?assertEqual(ok, gen_tcp:send(S, <<"invalid data">>)),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

timeout_peer_properties_exchanged(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    C0 = rabbit_stream_core:init(0),
    test_peer_properties(gen_tcp, S, C0),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

unauthenticated_client_rejected_authenticating(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    C0 = rabbit_stream_core:init(0),
    test_peer_properties(gen_tcp, S, C0),
    SaslHandshakeFrame = request(sasl_handshake),
    ?assertEqual(ok, gen_tcp:send(S, SaslHandshakeFrame)),
    ?awaitMatch({error, closed}, gen_tcp:send(S, <<"invalid data">>),
                ?WAIT).

timeout_authenticating(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    C0 = rabbit_stream_core:init(0),
    test_peer_properties(gen_tcp, S, C0),
    _Frame = request(sasl_handshake),
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

timeout_close_sent(Config) ->
    Port = get_stream_port(Config),
    {ok, S} = gen_tcp:connect("localhost", Port, [{active, false}, {mode, binary}]),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(gen_tcp, S, C0),
    C2 = test_authenticate(gen_tcp, S, C1),
    % Trigger rabbit_stream_reader to transition to state close_sent
    NonExistentCommand = 999,
    IOData = <<?REQUEST:1, NonExistentCommand:15, ?VERSION_1:16>>,
    Size = iolist_size(IOData),
    Frame = [<<Size:32>> | IOData],
    ok = gen_tcp:send(S, Frame),
    {{request, _CorrelationID,
      {close, ?RESPONSE_CODE_UNKNOWN_FRAME, <<"unknown frame">>}},
     _Config} =
        receive_commands(gen_tcp, S, C2),
    % Now, rabbit_stream_reader is in state close_sent.
    ?assertEqual(closed, wait_for_socket_close(gen_tcp, S, 1)).

max_segment_size_bytes_validation(Config) ->
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    {ok, S} = Transport:connect("localhost", Port,
                                [{active, false}, {mode, binary}]),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    Stream = <<"stream-max-segment-size">>,
    CreateStreamFrame = request({create_stream, Stream,
                                 #{<<"stream-max-segment-size-bytes">> =>
                                   <<"3000000001">>}}),
    ok = Transport:send(S, CreateStreamFrame),
    {Cmd, C3} = receive_commands(Transport, S, C2),
    ?assertMatch({response, 1,
                  {create_stream, ?RESPONSE_CODE_PRECONDITION_FAILED}},
                 Cmd),
    ok = Transport:send(S, request(2, {create_stream, Stream,
                                       #{<<"stream-max-segment-size-bytes">> =>
                                         <<"8">>}})),
    {Cmd2, C4} = receive_commands(Transport, S, C3),
    ?assertMatch({response, 2,
                  {create_stream, ?RESPONSE_CODE_PRECONDITION_FAILED}},
                 Cmd2),
    test_close(Transport, S, C4),
    ok.

close_connection_on_consumer_update_timeout(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),

    SubId = 42,
    Props = #{<<"single-active-consumer">> => <<"true">>,
              <<"name">> => <<"foo">>},
    {ok, C2} = stream_test_utils:subscribe(S, C1, Stream, SubId, 10, Props),

    {Cmd, _C3} = receive_commands(S, C2),
    ?assertMatch({request, _, {consumer_update, SubId, true}}, Cmd),
    closed = wait_for_socket_close(S, 10),

    {ok, Sb, Cb0} = stream_test_utils:connect(Config, 0),
    {ok, Cb1} = stream_test_utils:delete_stream(Sb, Cb0, Stream),
    stream_test_utils:close(Sb, Cb1),
    closed = wait_for_socket_close(Sb, 10),
    ok.

set_filter_size(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),

    Tests = [
             {128, ?RESPONSE_CODE_OK},
             {15, ?RESPONSE_CODE_PRECONDITION_FAILED},
             {256, ?RESPONSE_CODE_PRECONDITION_FAILED}
            ],

    C3 = lists:foldl(fun({Size, ExpectedResponseCode}, Conn0) ->
                             Frame = request({create_stream, Stream,
                                              #{<<"stream-filter-size-bytes">> => integer_to_binary(Size)}}),
                             ok = Transport:send(S, Frame),
                             {Cmd, Conn1} = receive_commands(Transport, S, Conn0),
                             ?assertMatch({response, 1, {create_stream, ExpectedResponseCode}}, Cmd),
                             Conn1
                     end, C2, Tests),

    _ = test_close(Transport, S, C3),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

vhost_connection_limit(Config) ->
    ?awaitMatch(0, count_connections_per_vhost(Config), 30000),
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),

    %% First connection
    {ok, S1} = T:connect("localhost", Port, Opts),
    C1_0 = rabbit_stream_core:init(0),
    C1_1 = test_peer_properties(T, S1, C1_0),
    C1_2 = test_authenticate(T, S1, C1_1),

    %% Second connection
    {ok, S2} = T:connect("localhost", Port, Opts),
    C2_0 = rabbit_stream_core:init(0),
    C2_1 = test_peer_properties(T, S2, C2_0),
    C2_2 = test_authenticate(T, S2, C2_1),

    ?assertEqual(2, count_connections_per_vhost(Config)),

    %% Third connection should fail
    {ok, S3} = T:connect("localhost", Port, Opts),
    C3_0 = rabbit_stream_core:init(0),
    C3_1 = test_peer_properties(T, S3, C3_0),
    C3_2 = test_plain_sasl_authenticate(T, S3, sasl_handshake(T, S3, C3_1), <<"guest">>),

    {Tune, C3_3} = receive_commands(T, S3, C3_2),
    {tune, ?DEFAULT_FRAME_MAX, ?DEFAULT_HEARTBEAT} = Tune,

    TuneFrame = rabbit_stream_core:frame({response, 0, {tune, ?DEFAULT_FRAME_MAX, 0}}),
    ok = T:send(S3, TuneFrame),

    OpenFrame = request(3, {open, <<"/">>}),
    ok = T:send(S3, OpenFrame),

    {Cmd, _C3_4} = receive_commands(T, S3, C3_3),
    ?assertMatch({response, 3, {open, ?RESPONSE_VHOST_ACCESS_FAILURE, _}}, Cmd),

    _ = test_close(T, S1, C1_2),
    _ = test_close(T, S2, C2_2),
    closed = wait_for_socket_close(T, S1, 10),
    closed = wait_for_socket_close(T, S2, 10),
    closed = wait_for_socket_close(T, S3, 10),
    ok.

user_connection_limit(Config) ->
    ?awaitMatch(0, count_connections_per_vhost(Config), 30000),
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),

    %% First connection
    {ok, S1} = T:connect("localhost", Port, Opts),
    C1_0 = rabbit_stream_core:init(0),
    C1_1 = test_peer_properties(T, S1, C1_0),
    C1_2 = test_authenticate(T, S1, C1_1),

    ?assertEqual(1, count_connections_per_vhost(Config)),

    %% Second connection should fail
    {ok, S2} = T:connect("localhost", Port, Opts),
    C2_0 = rabbit_stream_core:init(0),
    C2_1 = test_peer_properties(T, S2, C2_0),
    C2_2 = test_plain_sasl_authenticate(T, S2, sasl_handshake(T, S2, C2_1), <<"guest">>),

    %% Read tune frame from server
    {Tune, C2_3} = receive_commands(T, S2, C2_2),
    {tune, ?DEFAULT_FRAME_MAX, ?DEFAULT_HEARTBEAT} = Tune,

    %% Manually send tune and open frames
    TuneFrame = rabbit_stream_core:frame({response, 0, {tune, ?DEFAULT_FRAME_MAX, 0}}),
    ok = T:send(S2, TuneFrame),

    OpenFrame = request(3, {open, <<"/">>}),
    ok = T:send(S2, OpenFrame),

    {Cmd, _C2_4} = receive_commands(T, S2, C2_3),
    ?assertMatch({response, 3, {open, ?RESPONSE_VHOST_ACCESS_FAILURE, _}}, Cmd),

    _ = test_close(T, S1, C1_2),
    closed = wait_for_socket_close(T, S1, 10),
    closed = wait_for_socket_close(T, S2, 10),
    ok.

node_connection_limit(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),

    %% First connection should fail because limit is 0
    {ok, S1} = T:connect("localhost", Port, Opts),
    C1_0 = rabbit_stream_core:init(0),
    C1_1 = test_peer_properties(T, S1, C1_0),
    C1_2 = test_plain_sasl_authenticate(T, S1, sasl_handshake(T, S1, C1_1), <<"guest">>),

    %% Read tune frame from server
    {Tune, C1_3} = receive_commands(T, S1, C1_2),
    {tune, ?DEFAULT_FRAME_MAX, ?DEFAULT_HEARTBEAT} = Tune,

    %% Manually send tune and open frames
    TuneFrame = rabbit_stream_core:frame({response, 0, {tune, ?DEFAULT_FRAME_MAX, 0}}),
    ok = T:send(S1, TuneFrame),

    OpenFrame = request(3, {open, <<"/">>}),
    ok = T:send(S1, OpenFrame),

    {Cmd, _C1_4} = receive_commands(T, S1, C1_3),
    ?assertMatch({response, 3, {open, ?RESPONSE_VHOST_ACCESS_FAILURE, _}}, Cmd),

    closed = wait_for_socket_close(T, S1, 10),
    ok.

open_must_follow_tune(Config) ->
    ?awaitMatch(0, count_connections_per_vhost(Config), 30000),
    T = gen_tcp,
    Null = 0,
    Auth = request(2, {sasl_authenticate, <<"PLAIN">>, <<Null:8, "guest", Null:8, "guest">>}),
    Tune = rabbit_stream_core:frame({response, 0, {tune, ?DEFAULT_FRAME_MAX, 0}}),
    Open = request(3, {open, <<"/">>}),

    {S0, C0} = connect_and_handshake(T, Config),
    ok = T:send(S0, [Auth, Open]),
    ?assertMatch({{response, 2, {sasl_authenticate, ?RESPONSE_CODE_OK}}, _},
                 receive_commands(T, S0, C0)),
    closed = recv_until_closed(T, S0),

    {S1, _} = authenticate_until_tune(T, Config),
    ok = T:send(S1, Open),
    closed = recv_until_closed(T, S1),
    ?awaitMatch(0, count_connections_per_vhost(Config), 30000),

    {S2, C2} = authenticate_until_tune(T, Config),
    ok = T:send(S2, [Tune, Open]),
    {{response, 3, {open, ?RESPONSE_CODE_OK, _}}, C2_1} = receive_commands(T, S2, C2),
    ?assertEqual(1, count_connections_per_vhost(Config)),
    _ = test_close(T, S2, C2_1),
    closed = wait_for_socket_close(T, S2, 10),
    ?awaitMatch(0, count_connections_per_vhost(Config), 30000).

connect_and_handshake(T, Config) ->
    {ok, S} = T:connect("localhost", get_port(T, Config), get_opts(T)),
    {S, sasl_handshake(T, S, test_peer_properties(T, S, rabbit_stream_core:init(0)))}.

authenticate_until_tune(T, Config) ->
    {S, C0} = connect_and_handshake(T, Config),
    {{tune, _, _}, C} = receive_commands(T, S, test_plain_sasl_authenticate(T, S, C0, <<"guest">>)),
    {S, C}.

recv_until_closed(T, S) ->
    case T:recv(S, 0, 10000) of
        {ok, _} -> recv_until_closed(T, S);
        {error, closed} -> closed
    end.

connection_registration(Config) ->
    ?awaitMatch(0, count_connections_per_vhost(Config), 30000),
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    ok = rpc(Config, 0, sys, suspend, [rabbit_event]),
    try
        {ok, S1} = T:connect("localhost", Port, Opts),
        C1 = test_authenticate(T, S1, test_peer_properties(T, S1, rabbit_stream_core:init(0))),
        ?assertEqual(1, count_connections_per_vhost(Config)),
        _ = test_close(T, S1, C1),
        closed = wait_for_socket_close(T, S1, 10)
    after
        ok = rpc(Config, 0, sys, resume, [rabbit_event])
    end,
    ?awaitMatch(0, count_connections_per_vhost(Config), 30000),

    rabbit_ct_broker_helpers:setup_meck(Config),
    Mod = rabbit_connection_tracking,
    ok = rpc(Config, 0, meck, new, [Mod, [no_link, passthrough]]),
    try
        ok = rpc(Config, 0, meck, expect, [Mod, connection_created, 1, {error, test}]),
        {ok, S2} = T:connect("localhost", Port, Opts),
        C2_1 = test_peer_properties(T, S2, rabbit_stream_core:init(0)),
        C2_2 = test_plain_sasl_authenticate(T, S2, sasl_handshake(T, S2, C2_1), <<"guest">>),
        {Cmd, _} = do_tune(T, S2, C2_2),
        ?assertMatch({response, 3, {open, ?RESPONSE_CODE_INTERNAL_ERROR, _}}, Cmd),
        closed = wait_for_socket_close(T, S2, 10),
        ?assertEqual(0, count_connections_per_vhost(Config))
    after
        ok = rpc(Config, 0, meck, unload, [Mod])
    end.

count_connections_per_vhost(Config)  ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0,
      rabbit_connection_tracking, count_local_tracked_items_in_vhost,
      [<<"/">>]).

vhost_queue_limit(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    C2 = test_authenticate(T, S, C1),
    QueueCount = rabbit_ct_broker_helpers:rpc(Config,
                                              0,
                                              rabbit_amqqueue,
                                              count,
                                              [<<"/">>]),
    {ok, QueueLimit} = rabbit_ct_broker_helpers:rpc(Config,
                                                    0,
                                                    rabbit_vhost_limit,
                                                    queue_limit,
                                                    [<<"/">>]),

    PartitionCount = QueueLimit - 1 - QueueCount,
    Name = atom_to_binary(?FUNCTION_NAME, utf8),
    Partitions = [unicode:characters_to_binary([Name, <<"-">>, integer_to_binary(N)]) || N <- lists:seq(0, PartitionCount)],
    Bks = [integer_to_binary(N) || N <- lists:seq(0, PartitionCount)],
    SsCreationFrame = request({create_super_stream, Name, Partitions, Bks, #{}}),
    ok = T:send(S, SsCreationFrame),
    {Cmd1, C3} = receive_commands(T, S, C2),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_OK}},
                 Cmd1),

    SsCreationFrameKo = request({create_super_stream,
                                 <<"exceed-queue-limit">>,
                                 [<<"s1">>, <<"s2">>, <<"s3">>],
                                 [<<"1">>, <<"2">>, <<"3">>], #{}}),

    ok = T:send(S, SsCreationFrameKo),
    {Cmd2, C4} = receive_commands(T, S, C3),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_PRECONDITION_FAILED}},
                 Cmd2),

    CreateStreamFrame = request({create_stream, <<"exceed-queue-limit">>, #{}}),
    ok = T:send(S, CreateStreamFrame),
    {Cmd3, C5} = receive_commands(T, S, C4),
    ?assertMatch({response, 1, {create_stream, ?RESPONSE_CODE_PRECONDITION_FAILED}}, Cmd3),

    SsDeletionFrame = request({delete_super_stream, Name}),
    ok = T:send(S, SsDeletionFrame),
    {Cmd4, C6} = receive_commands(T, S, C5),
    ?assertMatch({response, 1, {delete_super_stream, ?RESPONSE_CODE_OK}},
                 Cmd4),

    ok = T:send(S, request({create_stream, Name, #{}})),
    {Cmd5, C7} = receive_commands(T, S, C6),
    ?assertMatch({response, 1, {create_stream, ?RESPONSE_CODE_OK}}, Cmd5),

    ok = T:send(S, request({delete_stream, Name})),
    {Cmd6, _C8} = receive_commands(T, S, C7),
    ?assertMatch({response, 1, {delete_stream, ?RESPONSE_CODE_OK}}, Cmd6),

    ok.

connection_should_be_closed_on_token_expiry(Config) ->
    rabbit_ct_broker_helpers:setup_meck(Config),
    Mod = rabbit_access_control,
    ok = rpc(Config, 0, meck, new, [Mod, [no_link, passthrough]]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_user_loopback, 2, ok]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_vhost_access, 4, ok]),
    ok = rpc(Config, 0, meck, expect, [Mod, permission_cache_can_expire, 1, true]),
    Expiry = os:system_time(seconds) + 2,
    ok = rpc(Config, 0, meck, expect, [Mod, expiry_timestamp, 1, Expiry]),

    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    test_authenticate(T, S, C1),
    closed = wait_for_socket_close(T, S, 10),
    ok = rpc(Config, 0, meck, unload, [Mod]).

connection_should_be_closed_if_token_expired_at_open(Config) ->
    rabbit_ct_broker_helpers:setup_meck(Config),
    Mod = rabbit_access_control,
    ok = rpc(Config, 0, meck, new, [Mod, [no_link, passthrough]]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_user_loopback, 2, ok]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_vhost_access, 4, ok]),
    ok = rpc(Config, 0, meck, expect, [Mod, permission_cache_can_expire, 1, true]),
    Expiry = os:system_time(seconds) - 60,
    ok = rpc(Config, 0, meck, expect, [Mod, expiry_timestamp, 1, Expiry]),
    try
        T = gen_tcp,
        Port = get_port(T, Config),
        Opts = get_opts(T),
        {ok, S} = T:connect("localhost", Port, Opts),
        C0 = rabbit_stream_core:init(0),
        C1 = test_peer_properties(T, S, C0),
        test_authenticate(T, S, C1),
        closed = wait_for_socket_close(T, S, 10)
    after
        ok = rpc(Config, 0, meck, unload, [Mod])
    end.

connection_should_be_closed_if_token_expired_at_update_secret(Config) ->
    rabbit_ct_broker_helpers:setup_meck(Config),
    Mod = rabbit_access_control,
    ok = rpc(Config, 0, meck, new, [Mod, [no_link, passthrough]]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_user_loopback, 2, ok]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_vhost_access, 4, ok]),
    ok = rpc(Config, 0, meck, expect, [Mod, permission_cache_can_expire, 1, true]),
    Now = os:system_time(seconds),
    ok = rpc(Config, 0, meck, expect, [Mod, expiry_timestamp, 1, Now + 60]),
    try
        T = gen_tcp,
        Port = get_port(T, Config),
        Opts = get_opts(T),
        {ok, S} = T:connect("localhost", Port, Opts),
        C0 = rabbit_stream_core:init(0),
        C1 = test_peer_properties(T, S, C0),
        C2 = test_authenticate(T, S, C1),
        ok = rpc(Config, 0, meck, expect, [Mod, expiry_timestamp, 1, Now - 60]),
        expect_successful_authentication(
          try_authenticate(T, S, C2, <<"PLAIN">>, <<"guest">>, <<"guest">>)),
        closed = wait_for_socket_close(T, S, 10)
    after
        ok = rpc(Config, 0, meck, unload, [Mod])
    end.

should_receive_metadata_update_after_update_secret(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    C2 = test_authenticate(T, S, C1),

    Prefix = atom_to_binary(?FUNCTION_NAME, utf8),
    PublishStream = <<Prefix/binary, <<"-publish">>/binary>>,
    C3 = test_create_stream(T, S, PublishStream, C2),
    ConsumeStream = <<Prefix/binary, <<"-consume">>/binary>>,
    C4 = test_create_stream(T, S, ConsumeStream, C3),

    C5 = test_declare_publisher(T, S, 1, PublishStream, C4),
    C6 = test_subscribe(T, S, 1, ConsumeStream, C5),

    rabbit_ct_broker_helpers:setup_meck(Config),
    Mod = rabbit_stream_utils,
    ok = rpc(Config, 0, meck, new, [Mod, [no_link, passthrough]]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_write_permitted, 2, error]),
    ok = rpc(Config, 0, meck, expect, [Mod, check_read_permitted, 3, error]),

    C01 = expect_successful_authentication(try_authenticate(T, S, C6, <<"PLAIN">>, <<"guest">>, <<"guest">>)),

    {Meta1, C02} = receive_commands(T, S, C01),
    {metadata_update, Stream1, ?RESPONSE_CODE_STREAM_NOT_AVAILABLE} = Meta1,
    {Meta2, C03} = receive_commands(T, S, C02),
    {metadata_update, Stream2, ?RESPONSE_CODE_STREAM_NOT_AVAILABLE} = Meta2,
    ImpactedStreams = #{Stream1 => ok, Stream2 => ok},
    ?assert(maps:is_key(PublishStream, ImpactedStreams)),
    ?assert(maps:is_key(ConsumeStream, ImpactedStreams)),

    test_close(T, S, C03),
    closed = wait_for_socket_close(T, S, 10),

    ok = rpc(Config, 0, meck, unload, [Mod]),

    {ok, S2} = T:connect("localhost", Port, Opts),
    C20 = rabbit_stream_core:init(0),
    C21 = test_peer_properties(T, S2, C20),
    C22 = test_authenticate(T, S2, C21),
    C23 = test_delete_stream(T, S2, PublishStream, C22, false),
    C24 = test_delete_stream(T, S2, ConsumeStream, C23, false),
    test_close(T, S2, C24),
    closed = wait_for_socket_close(T, S2, 10),
    ok.

store_offset_requires_read_access(Config) ->
    Username = <<"test">>,
    rabbit_ct_broker_helpers:set_full_permissions(Config, Username, <<"/">>),

    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    C2 = test_authenticate(T, S, C1, Username),
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    C3 = test_create_stream(T, S, Stream, C2),

    C4 = test_subscribe(T, S, 1, Stream, C3),
    %% store_offset should work because the subscription is still active
    Reference = <<"foo">>,
    ok = store_offset(T, S, Reference, Stream, 42),
    {O42, C5} = query_expected_offset(T, S, C4, Reference, Stream, 42),
    ?assertEqual(42, O42),

    C6 = test_unsubscribe(T, S, 1, C5),
    %% store_offset should still work because the user has read access to the stream
    ok = store_offset(T, S, Reference, Stream, 43),
    {O43, C7} = query_expected_offset(T, S, C6, Reference, Stream, 43),
    ?assertEqual(43, O43),

    %% no read access anymore
    rabbit_ct_broker_helpers:set_permissions(Config, Username, <<"/">>,
                                             <<".*">>, <<".*">>, <<"foobar">>),
    %% this store_offset request will not work because no read access
    ok = store_offset(T, S, Reference, Stream, 44),

    %% providing read access back to be able to query_offset
    rabbit_ct_broker_helpers:set_full_permissions(Config, Username, <<"/">>),
    %% we never get the offset from the last query_offset attempt
    {Timeout, C8} = query_expected_offset(T, S, C7, Reference, Stream, 44),
    ?assertMatch(timeout, Timeout),

    C9 = test_delete_stream(T, S, Stream, C8, true),
    test_close(T, S, C9),
    closed = wait_for_socket_close(T, S, 10),
    ok.

metadata_requires_read_or_write_access(Config) ->
    Username = <<"test">>,
    rabbit_ct_broker_helpers:set_full_permissions(Config, Username, <<"/">>),

    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    C2 = test_authenticate(T, S, C1, Username),
    FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
    Stream1 = <<FunctionName/binary, "_1">>,
    Stream2 = <<FunctionName/binary, "_2">>,
    C3 = test_create_stream(T, S, Stream1, C2),
    C4 = test_create_stream(T, S, Stream2, C3),

    %% both streams are accessible
    ok = T:send(S, request({metadata, [Stream1, Stream2]})),
    {Cmd1, C5} = receive_commands(T, S, C4),
    ?assertMatch({response, 1, {metadata, _, #{Stream1 := {_, _}, Stream2 := {_, _}}}}, Cmd1),

    %% no read/write access anymore
    rabbit_ct_broker_helpers:set_permissions(Config, Username, <<"/">>,
                                             <<".*">>, <<"foobar">>, <<"foobar">>),
    %% metadata request fails because the user has no read/write access to any stream
    ok = T:send(S, request({metadata, [Stream1, Stream2]})),
    {Cmd2, C6} = receive_commands(T, S, C5),
    ?assertMatch({response, 1,
                  {metadata, _, #{Stream1 := stream_not_allowed, Stream2 := stream_not_allowed}}}, Cmd2),

    %% give read access to only stream1
    rabbit_ct_broker_helpers:set_permissions(Config, Username, <<"/">>,
                                             <<".*">>, <<"foobar">>, Stream1),
    %% metadata request returns topology for only the authorized stream
    ok = T:send(S, request({metadata, [Stream1, Stream2]})),
    {Cmd3, C7} = receive_commands(T, S, C6),
    {response, 1, {metadata, _, MetaMap}} = Cmd3,
    ?assertMatch(#{Stream1 := {_, _}}, MetaMap),
    ?assertMatch(#{Stream2 := stream_not_allowed}, MetaMap),

    %% give write access to only stream1
    rabbit_ct_broker_helpers:set_permissions(Config, Username, <<"/">>,
                                             <<".*">>, Stream1, <<"foobar">>),
    %% metadata request returns topology for only the authorized stream
    ok = T:send(S, request({metadata, [Stream1, Stream2]})),
    {Cmd4, C8} = receive_commands(T, S, C7),
    {response, 1, {metadata, _, MetaMap}} = Cmd4,
    ?assertMatch(#{Stream1 := {_, _}}, MetaMap),
    ?assertMatch(#{Stream2 := stream_not_allowed}, MetaMap),

    %% restore full permissions to delete the streams
    rabbit_ct_broker_helpers:set_full_permissions(Config, Username, <<"/">>),
    C9 = test_delete_stream(T, S, Stream1, C8, false),
    C10 = test_delete_stream(T, S, Stream2, C9, false),
    test_close(T, S, C10),
    closed = wait_for_socket_close(T, S, 10),
    ok.

route_to_recent_history_exchange(Config) ->
    {ok, _} = application:ensure_all_started(amqp10_client),
    XName = atom_to_binary(?FUNCTION_NAME),
    QName = XName,

    T = gen_tcp,
    {S, C0} = connect_and_authenticate(T, Config),
    ok = T:send(S, request({route, <<"rk">>, XName})),
    {Cmd0, C1} = receive_commands(T, S, C0),
    ?assertMatch({response, 1, {route, ?RESPONSE_CODE_STREAM_DOES_NOT_EXIST, _}}, Cmd0),

    Host = rabbit_ct_helpers:get_config(Config, rmq_hostname),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Connection} = amqp10_client:open_connection(
                         #{address => Host,
                           port => Port,
                           container_id => <<"route test">>,
                           sasl => {plain, <<"guest">>, <<"guest">>}}),
    {ok, Session} = amqp10_client:begin_session_sync(Connection),
    {ok, LinkPair} = rabbitmq_amqp_client:attach_management_link_pair_sync(
                       Session, <<"mgmt">>),
    ok = rabbitmq_amqp_client:declare_exchange(
           LinkPair, XName, #{type => <<"x-recent-history">>}),

    ok = T:send(S, request({route, <<"rk">>, XName})),
    {Cmd1, C2} = receive_commands(T, S, C1),
    ?assertMatch({response, 1, {route, ?RESPONSE_CODE_OK, []}}, Cmd1),

    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName,
                #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>}}}),
    ok = rabbitmq_amqp_client:bind_queue(LinkPair, QName, XName, <<"rk">>, #{}),

    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, <<"/queues/", QName/binary>>,
                       settled),
    {ok, Msg} = amqp10_client:get_msg(Receiver, 5000),
    ?assertEqual(#'v1_0.amqp_value'{content = null}, amqp10_msg:body(Msg)),

    {ok, #{message_count := 0}} = rabbitmq_amqp_client:delete_queue(LinkPair, QName),
    ok = rabbitmq_amqp_client:delete_exchange(LinkPair, XName),
    ok = rabbitmq_amqp_client:detach_management_link_pair_sync(LinkPair),
    ok = amqp10_client:close_connection(Connection),
    test_close(T, S, C2),
    closed = wait_for_socket_close(T, S, 10),
    ok.

route_partitions_require_read_or_write_access(Config) ->
    Username = <<"test">>,
    rabbit_ct_broker_helpers:set_full_permissions(Config, Username, <<"/">>),

    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    C2 = test_authenticate(T, S, C1, Username),
    Ss = atom_to_binary(?FUNCTION_NAME, utf8),
    Partitions = [unicode:characters_to_binary([Ss, <<"-">>, integer_to_binary(N)])
                  || N <- lists:seq(0, 2)],
    Bks = [integer_to_binary(N) || N <- lists:seq(0, 2)],

    %% create the super stream
    ok = T:send(S, request({create_super_stream, Ss, Partitions, Bks, #{}})),
    {Cmd1, C3} = receive_commands(T, S, C2),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_OK}}, Cmd1),

    %% route and partitions should succeed with full permissions
    RouteFrame = request({route, <<"0">>, Ss}),
    ok = T:send(S, RouteFrame),
    {Cmd2, C4} = receive_commands(T, S, C3),
    ?assertMatch({response, 1, {route, ?RESPONSE_CODE_OK, _}}, Cmd2),

    PartitionsFrame = request({partitions, Ss}),
    ok = T:send(S, PartitionsFrame),
    {Cmd3, C5} = receive_commands(T, S, C4),
    ?assertMatch({response, 1, {partitions, ?RESPONSE_CODE_OK, Partitions}}, Cmd3),

    %% remove read access
    rabbit_ct_broker_helpers:set_permissions(Config, Username, <<"/">>,
                                             <<".*">>, <<".*">>, <<"foobar">>),

    %% route should succeed, it requires write access and has it
    %% (route is used by producers to route messages)
    ok = T:send(S, RouteFrame),
    {Cmd4, C6} = receive_commands(T, S, C5),
    ?assertMatch({response, 1, {route, ?RESPONSE_CODE_OK, _}}, Cmd4),

    %% partitions should succeed, it requires read or write
    %% (partitions is used by both producers and consumers)
    ok = T:send(S, PartitionsFrame),
    {Cmd5, C7} = receive_commands(T, S, C6),
    ?assertEqual({response, 1, {partitions, ?RESPONSE_CODE_OK, Partitions}}, Cmd5),

    %% remove write access
    rabbit_ct_broker_helpers:set_permissions(Config, Username, <<"/">>,
                                             <<".*">>, <<"foobar">>, <<".*">>),

    %% route should fail, it needs write access
    ok = T:send(S, RouteFrame),
    {Cmd6, C8} = receive_commands(T, S, C7),
    ?assertMatch({response, 1, {route, ?RESPONSE_CODE_ACCESS_REFUSED, _}}, Cmd6),

    %% partitions should succeed, it requires read or write
    ok = T:send(S, PartitionsFrame),
    {Cmd7, C9} = receive_commands(T, S, C8),
    ?assertEqual({response, 1, {partitions, ?RESPONSE_CODE_OK, Partitions}}, Cmd7),

    %% remove read and write access
    rabbit_ct_broker_helpers:set_permissions(Config, Username, <<"/">>,
                                             <<".*">>, <<"foobar">>, <<"foobar">>),

    %% route should fail, it needs write access
    ok = T:send(S, RouteFrame),
    {Cmd8, C10} = receive_commands(T, S, C9),
    ?assertMatch({response, 1, {route, ?RESPONSE_CODE_ACCESS_REFUSED, _}}, Cmd8),

    %% partitions should fail, it requires read or write
    ok = T:send(S, PartitionsFrame),
    {Cmd9, C11} = receive_commands(T, S, C10),
    ?assertEqual({response, 1, {partitions, ?RESPONSE_CODE_ACCESS_REFUSED, []}}, Cmd9),

    %% restore full permissions to delete the super stream
    rabbit_ct_broker_helpers:set_full_permissions(Config, Username, <<"/">>),
    ok = T:send(S, request({delete_super_stream, Ss})),
    {Cmd10, C12} = receive_commands(T, S, C11),
    ?assertMatch({response, 1, {delete_super_stream, ?RESPONSE_CODE_OK}}, Cmd10),

    test_close(T, S, C12),
    closed = wait_for_socket_close(T, S, 10),
    ok.

offset_lag_calculation(Config) ->
    FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
    Port = get_port(gen_tcp, Config),
    ConnectionName = FunctionName,
    {ok, S, C0} = stream_test_utils:connect_pp(Port,
                                               #{<<"connection_name">> => ConnectionName}),

    St = FunctionName,
    {ok, C1} = stream_test_utils:create_stream(S, C0, St),

    SubId = 1,
    TheFuture = os:system_time(millisecond) + 60 * 60 * 1_000,
    C2 = lists:foldl(
           fun(OffsetSpec, C00) ->
                   {ok, C01} = stream_test_utils:subscribe(S, C00, St, SubId,
                                                           10, #{}, OffsetSpec),
                   ConsumerInfo = consumer_offset_info(Config, ConnectionName),
                   %% no messages yet
                   ?assertEqual({0, 0}, ConsumerInfo),
                   {ok, C02} = stream_test_utils:unsubscribe(S, C01, SubId),
                   C02
           end, C1, [first, last, next, 0, 1_000, {timestamp, TheFuture}]),

    %% we publish to have a first chunk with (MsgCount - 1) messages
    %% and a second chunk with 1 message
    PubId = 1,
    {ok, C3} = stream_test_utils:declare_publisher(S, C2, St, PubId),
    MessageCount = 10,
    Body = <<"hello">>,
    {ok, C4} = stream_test_utils:publish(S, C3, PubId, 1,
                                         lists:duplicate(MessageCount - 1, Body)),
    %% to make sure to have 2 chunks
    timer:sleep(200),
    {ok, C5} = stream_test_utils:publish(S, C4, PubId, 1, [Body]),
    {ok, C6} = stream_test_utils:delete_publisher(S, C5, PubId),

    NextOffset = MessageCount,
    C7 = lists:foldl(
           fun({OffsetSpec, ReceiveDeliver, CheckFun}, C00) ->
                   {ok, C01} = stream_test_utils:subscribe(S, C00, St, SubId,
                                                           1, #{}, OffsetSpec),

                   C03 = case ReceiveDeliver of
                             true ->
                                 {{deliver_v2, SubId, _, _}, C02} = receive_commands(S, C01),
                                 C02;
                             _ ->
                                 C01
                         end,
                   {Offset, Lag} = consumer_offset_info(Config, ConnectionName),
                   CheckFun(Offset, Lag),
                   {ok, C04} = stream_test_utils:unsubscribe(S, C03, SubId),
                   C04
           end, C6, [{first, true,
                      fun(Offset, Lag) ->
                              ?assert(Offset < MessageCount - 1, "first, not all chunks consumed"),
                              ?assert(Lag > 0, "first, not all messages consumed")
                      end},
                     {last, true,
                      fun(Offset, Lag) ->
                              ?assertEqual(MessageCount - 1, Offset, "last offset for last spec"),
                              ?assertEqual(0, Lag, "no offset lag for last spec")
                      end},
                     {next, false,
                      fun(Offset, Lag) ->
                              ?assertEqual(NextOffset, Offset, "next, offset should be at the end of the stream"),
                              ?assert(Lag =:= 0, "next, offset lag should be 0")
                      end},
                     {0, true,
                      fun(Offset, Lag) ->
                              ?assert(Offset < MessageCount - 1, "offset spec = 0, not all chunks consumed"),
                              ?assert(Lag > 0, "offset spec = 0, not all messages consumed")
                      end},
                     {1_000, false,
                      fun(Offset, Lag) ->
                              ?assertEqual(NextOffset, Offset, "offset spec = 1000, offset should be at the end of the stream"),
                              ?assert(Lag =:= 0, "offset spec = 1000, offset lag should be 0")
                      end},
                     {{timestamp, TheFuture}, false,
                      fun(Offset, Lag) ->
                              ?assertEqual(NextOffset, Offset, "offset spec in future, offset should be at the end of the stream"),
                              ?assert(Lag =:= 0, "offset spec in future , offset lag should be 0")
                      end}]),

    {ok, C8} = stream_test_utils:delete_stream(S, C7, St),
    {ok, _} = stream_test_utils:close(S, C8),
    ok.

authentication_error_should_close_with_delay(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    Start = erlang:monotonic_time(millisecond),
    _ = expect_unsuccessful_authentication(
      try_authenticate(T, S, C1, <<"PLAIN">>, <<"guest">>, <<"wrong password">>),
        ?RESPONSE_AUTHENTICATION_FAILURE),
    End = erlang:monotonic_time(millisecond),
    %% the stream reader module defines the delay (3 seconds)
    ?assert(End - Start > 2_000),
    closed = wait_for_socket_close(T, S, 10),
    ok.

unauthorized_vhost_access_should_close_with_delay(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    User = <<"other">>,
    C2 = test_plain_sasl_authenticate(T, S, sasl_handshake(T, S, C1), User),
    Start = erlang:monotonic_time(millisecond),
    R = do_tune(T, S, C2),
    ?assertMatch({{response,_,{open, 12, _}}, _}, R),
    End = erlang:monotonic_time(millisecond),
    %% the stream reader module defines the delay (3 seconds)
    ?assert(End - Start > 2_000),
    closed = wait_for_socket_close(T, S, 10),
    ok.

vhost_access_check_uses_proxy_protocol_client_address(Config) ->
    T = gen_tcp,
    Port = get_port(T, Config),
    Opts = get_opts(T),
    {ok, S} = T:connect("localhost", Port, Opts),
    ok = T:send(S, "PROXY TCP4 192.168.1.1 192.168.1.2 80 81\r\n"),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(T, S, C0),
    User = <<"other">>,
    Call = [rabbit_auth_backend_internal, check_vhost_access,
            ['_', <<"/">>, #{peeraddr => {192, 168, 1, 1}}]],
    C2 = test_authenticate(T, S, C1, User),
    ?assertEqual(1, rpc(Config, 0, meck, num_calls, Call)),
    C3 = expect_successful_authentication(
           try_authenticate(T, S, C2, <<"PLAIN">>, User, User)),
    ?assertEqual(2, rpc(Config, 0, meck, num_calls, Call)),
    _C4 = test_close(T, S, C3),
    closed = wait_for_socket_close(T, S, 10),
    ok.

test_publisher_with_too_long_reference_errors(Config) ->
  FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
  T = gen_tcp,
  Port = get_port(T, Config),
  Opts = get_opts(T),
  {ok, S} = T:connect("localhost", Port, Opts),
  C0 = rabbit_stream_core:init(0),
  ConnectionName = FunctionName,
  C1 = test_peer_properties(T, S, #{<<"connection_name">> => ConnectionName}, C0),
  C2 = test_authenticate(T, S, C1),

  Stream = FunctionName,
  C3 = test_create_stream(T, S, Stream, C2),

  MaxSize = 255,
  ReferenceOK = iolist_to_binary(lists:duplicate(MaxSize, <<"a">>)),
  ReferenceKO = iolist_to_binary(lists:duplicate(MaxSize + 1, <<"a">>)),

  Tests = [{1, ReferenceOK, ?RESPONSE_CODE_OK},
           {2, ReferenceKO, ?RESPONSE_CODE_PRECONDITION_FAILED}],

  C4 = lists:foldl(fun({PubId, Ref, ExpectedResponseCode}, CAcc) ->
     F = request({declare_publisher, PubId, Ref, Stream}),
     ok = T:send(S, F),
     {Cmd, CNext} = receive_commands(T, S, CAcc),
     ?assertMatch({response, 1, {declare_publisher, ExpectedResponseCode}}, Cmd),
     CNext
   end, C3, Tests),

  C5 = test_delete_stream(T, S, Stream, C4),
  test_close(T, S, C5),
  ok.

test_consumer_with_too_long_reference_errors(Config) ->
  FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
  T = gen_tcp,
  Port = get_port(T, Config),
  Opts = get_opts(T),
  {ok, S} = T:connect("localhost", Port, Opts),
  C0 = rabbit_stream_core:init(0),
  ConnectionName = FunctionName,
  C1 = test_peer_properties(T, S, #{<<"connection_name">> => ConnectionName}, C0),
  C2 = test_authenticate(T, S, C1),

  Stream = FunctionName,
  C3 = test_create_stream(T, S, Stream, C2),

  MaxSize = 255,
  ReferenceOK = iolist_to_binary(lists:duplicate(MaxSize, <<"a">>)),
  ReferenceKO = iolist_to_binary(lists:duplicate(MaxSize + 1, <<"a">>)),

  Tests = [{1, ReferenceOK, ?RESPONSE_CODE_OK},
           {2, ReferenceKO, ?RESPONSE_CODE_PRECONDITION_FAILED}],

  C4 = lists:foldl(fun({SubId, Ref, ExpectedResponseCode}, CAcc) ->
     F = request({subscribe, SubId, Stream, first, 1, #{<<"name">> => Ref}}),
     ok = T:send(S, F),
     {Cmd, CNext} = receive_commands(T, S, CAcc),
     ?assertMatch({response, 1, {subscribe, ExpectedResponseCode}}, Cmd),
     CNext
   end, C3, Tests),

  C5 = test_delete_stream(T, S, Stream, C4),
  test_close(T, S, C5),
  ok.

declare_publisher_max_reached(Config) ->
  FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
  T = gen_tcp,
  Port = get_port(T, Config),
  Opts = get_opts(T),
  {ok, S} = T:connect("localhost", Port, Opts),
  C0 = rabbit_stream_core:init(0),
  ConnectionName = FunctionName,
  C1 = test_peer_properties(T, S, #{<<"connection_name">> => ConnectionName}, C0),
  C2 = test_authenticate(T, S, C1),

  Stream = FunctionName,
  C3 = test_create_stream(T, S, Stream, C2),

  Tests = [{Id, ?RESPONSE_CODE_OK} || Id <- lists:seq(0, 255)] ++
          [{0, ?RESPONSE_CODE_PRECONDITION_FAILED}],

  C4 = lists:foldl(fun({PubId, ExpectedResponseCode}, CAcc) ->
     F = request({declare_publisher, PubId, <<>>, Stream}),
     ok = T:send(S, F),
     {Cmd, CNext} = receive_commands(T, S, CAcc),
     ?assertMatch({response, 1, {declare_publisher, ExpectedResponseCode}}, Cmd),
     CNext
   end, C3, Tests),

  C5 = test_delete_stream(T, S, Stream, C4),
  test_close(T, S, C5),
  ok.

subscribe_max_reached(Config) ->
  FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
  T = gen_tcp,
  Port = get_port(T, Config),
  Opts = get_opts(T),
  {ok, S} = T:connect("localhost", Port, Opts),
  C0 = rabbit_stream_core:init(0),
  ConnectionName = FunctionName,
  C1 = test_peer_properties(T, S, #{<<"connection_name">> => ConnectionName}, C0),
  C2 = test_authenticate(T, S, C1),

  Stream = FunctionName,
  C3 = test_create_stream(T, S, Stream, C2),

  Tests = [{Id, ?RESPONSE_CODE_OK} || Id <- lists:seq(0, 255)] ++
          [{0, ?RESPONSE_CODE_PRECONDITION_FAILED}],

  C4 = lists:foldl(fun({SubId, ExpectedResponseCode}, CAcc) ->
     F = request({subscribe, SubId, Stream, first, 10, #{}}),
     ok = T:send(S, F),
     {Cmd, CNext} = receive_commands(T, S, CAcc),
     ?assertMatch({response, 1, {subscribe, ExpectedResponseCode}}, Cmd),
     CNext
   end, C3, Tests),

  C5 = test_delete_stream(T, S, Stream, C4),
  test_close(T, S, C5),
  ok.

subscribe_max_properties_exceeded(Config) ->
  T = gen_tcp,
  Stream = atom_to_binary(?FUNCTION_NAME, utf8),
  {S, C0} = connect_and_authenticate(T, Config),
  C1 = test_create_stream(T, S, Stream, C0),
  Props = fun(N) -> #{integer_to_binary(I) => <<>> || I <- lists:seq(1, N)} end,
  C2 = test_subscribe(T, S, 0, Stream, Props(513),
                      ?RESPONSE_CODE_PRECONDITION_FAILED, C1),
  C3 = test_subscribe(T, S, 0, Stream, Props(512), ?RESPONSE_CODE_OK, C2),
  C4 = test_delete_stream(T, S, Stream, C3),
  test_close(T, S, C4),
  ok.

subscribe_unsubscribe_should_create_events(Config) ->
    HandlerMod = rabbit_list_test_event_handler,
    rabbit_ct_broker_helpers:add_code_path_to_all_nodes(Config, HandlerMod),
    rabbit_ct_broker_helpers:rpc(Config, 0,
                                 gen_event,
                                 add_handler,
                                 [rabbit_event, HandlerMod, []]),
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = get_opts(Transport),
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_create_stream(Transport, S, Stream, C2),

    ?assertEqual([], filtered_events(Config, consumer_created)),
    ?assertEqual([], filtered_events(Config, consumer_deleted)),

    SubscriptionId = 42,
    C4 = test_subscribe(Transport, S, SubscriptionId, Stream, C3),

    ?awaitMatch([{event, consumer_created, _, _, _}], filtered_events(Config, consumer_created), ?WAIT),
    ?assertEqual([], filtered_events(Config, consumer_deleted)),

    C5 = test_unsubscribe(Transport, S, SubscriptionId, C4),

    ?awaitMatch([{event, consumer_deleted, _, _, _}], filtered_events(Config, consumer_deleted), ?WAIT),

    rabbit_ct_broker_helpers:rpc(Config, 0,
                                 gen_event,
                                 delete_handler,
                                 [rabbit_event, HandlerMod, []]),

    C6 = test_delete_stream(Transport, S, Stream, C5, false),
    _C7 = test_close(Transport, S, C6),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

test_stream_test_utils(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    {ok, C1} = stream_test_utils:create_stream(S, C0, Stream),
    PublisherId = 42,
    {ok, C2} = stream_test_utils:declare_publisher(S, C1, Stream, PublisherId),
    MsgPerBatch = 100,
    Payloads = lists:duplicate(MsgPerBatch, <<"m1">>),
    SequenceFrom1 = 1,
    {ok, C3} = stream_test_utils:publish(S, C2, PublisherId, SequenceFrom1, Payloads),

    %% subscribe past the existing messages, so exactly one chunk is delivered
    %% below, from the single message published after the subscription
    SubId = 1,
    {ok, C4} = stream_test_utils:subscribe_v2(S, C3, Stream, SubId, 1_000_000,
                                              #{}, next),
    {ok, C5} = stream_test_utils:publish(S, C4, PublisherId,
                                         SequenceFrom1 + MsgPerBatch, [<<"m2">>]),
    {{deliver_v2, SubId, _, _}, C6} = receive_commands(S, C5),
    ok = stream_test_utils:credit_v2(S, SubId, 1_000_000),
    {ok, C7} = stream_test_utils:unsubscribe(S, C6, SubId),

    {ok, C8} = stream_test_utils:delete_publisher(S, C7, PublisherId),
    {ok, C9} = stream_test_utils:delete_stream(S, C8, Stream),
    {ok, _} = stream_test_utils:close(S, C9),
    ok.

sac_subscription_with_partition_index_conflict_should_return_error(Config) ->
    T = gen_tcp,
    App = <<"app-1">>,
    {ok, S, C0} = stream_test_utils:connect(Config, 0),
    Ss = atom_to_binary(?FUNCTION_NAME, utf8),
    Partition = unicode:characters_to_binary([Ss, <<"-0">>]),
    SsCreationFrame = request({create_super_stream, Ss, [Partition], [<<"0">>], #{}}),
    ok = T:send(S, SsCreationFrame),
    {Cmd1, C1} = receive_commands(T, S, C0),
    ?assertMatch({response, 1, {create_super_stream, ?RESPONSE_CODE_OK}},
                 Cmd1),

    SacSubscribeFrame = request({subscribe, 0, Partition,
                                 first, 1,
                                 #{<<"single-active-consumer">> => <<"true">>,
                                   <<"name">> => App}}),
    ok = T:send(S, SacSubscribeFrame),
    {Cmd2, C2} = receive_commands(T, S, C1),
    ?assertMatch({response, 1, {subscribe, ?RESPONSE_CODE_OK}},
                 Cmd2),
    {Cmd3, C3} = receive_commands(T, S, C2),
    ?assertMatch({request,0,{consumer_update,0,true}},
                 Cmd3),

    SsSubscribeFrame = request({subscribe, 1, Partition,
                                 first, 1,
                                 #{<<"super-stream">> => Ss,
                                   <<"single-active-consumer">> => <<"true">>,
                                   <<"name">> => App}}),
    ok = T:send(S, SsSubscribeFrame),
    {Cmd4, C4} = receive_commands(T, S, C3),
    ?assertMatch({response, 1, {subscribe, ?RESPONSE_CODE_PRECONDITION_FAILED}},
                 Cmd4),

    {ok, C5} = stream_test_utils:unsubscribe(S, C4, 0),

    SsDeletionFrame = request({delete_super_stream, Ss}),
    ok = T:send(S, SsDeletionFrame),
    {Cmd5, C5} = receive_commands(T, S, C5),
    ?assertMatch({response, 1, {delete_super_stream, ?RESPONSE_CODE_OK}},
                 Cmd5),

    {ok, _} = stream_test_utils:close(S, C5),
    ok.

test_metadata_with_advertised_hints(Config) ->
    Transports = [gen_tcp, ssl],
    lists:foreach(
      fun(Transport) ->
              FunctionName = atom_to_binary(?FUNCTION_NAME, utf8),
              TransportBin = atom_to_binary(Transport, utf8),
              Stream = <<FunctionName/binary, <<"_">>/binary, TransportBin/binary>>,
              Port = get_port(Transport, Config),
              Opts = get_opts(Transport),
              {ok, S} = Transport:connect("localhost", Port, Opts),
              C0 = rabbit_stream_core:init(0),
              C1 = test_peer_properties(Transport, S, C0),
              C2 = test_authenticate(Transport, S, C1),
              C3 = test_create_stream(Transport, S, Stream, C2),
              GetStreamNodes =
              fun(Conn0) ->
                      MetadataFrame = request({metadata, [Stream]}),
                      ok = Transport:send(S, MetadataFrame),
                      {Cmd, Conn1} = receive_commands(Transport, S, Conn0),
                      {response, 1,
                       {metadata, _Nodes,
                        #{Stream := {Node = {_H, _P}, _Replicas}}}} = Cmd,
                      {Conn1, Node}
              end,

              {C4, N1} = GetStreamNodes(C3),
              ?assertEqual({<<"localhost">>, Port}, N1),
              AdHost = rand:bytes(20),
              AdPort = rand:uniform(65535),
              {KH, KP} = case Transport of
                             gen_tcp ->
                                 {?K_AD_HOST, ?K_AD_PORT};
                             ssl ->
                                 {?K_AD_TLS_HOST, ?K_AD_TLS_PORT}
                         end,

              rpc(Config, 0, application, set_env, [rabbitmq_stream, KH, AdHost]),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KP, AdPort]),
              {C5, N2} = GetStreamNodes(C4),
              ?assertEqual({AdHost, AdPort}, N2),

              rpc(Config, 0, application, set_env, [rabbitmq_stream, KH, undefined]),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KP, undefined]),

              _ = test_close(Transport, S, C5),
              closed = wait_for_socket_close(Transport, S, 10)
      end, Transports),
    ok.

test_advertised_endpoint(Config) ->
    lists:foreach(
      fun(Transport) ->
              {ExpectedHostFun, ExpectedPortFun, KH, KP} =
                  case Transport of
                      tcp -> {host, port, ?K_AD_HOST, ?K_AD_PORT};
                      ssl -> {tls_host, tls_port, ?K_AD_TLS_HOST, ?K_AD_TLS_PORT}
                  end,
              AssertAgreement =
                  fun() ->
                          ExpectedHost = rpc(Config, 0, rabbit_stream,
                                             ExpectedHostFun, []),
                          ExpectedPort = rpc(Config, 0, rabbit_stream,
                                             ExpectedPortFun, []),
                          ?assertEqual({ExpectedHost, ExpectedPort},
                                       rpc(Config, 0, rabbit_stream,
                                          advertised_endpoint, [Transport]))
                  end,

              AssertAgreement(),

              AdHost = rand:bytes(20),
              AdPort = rand:uniform(65535),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KH, AdHost]),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KP, AdPort]),
              AssertAgreement(),

              rpc(Config, 0, application, set_env, [rabbitmq_stream, KH, undefined]),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KP, undefined])
      end, [tcp, ssl]),
    ok.

test_connection_properties_with_advertised_hints(Config) ->
    TestFun =
        fun(Transport, ExpectedHost, ExpectedPort) ->
                Port = get_port(Transport, Config),
                Opts = get_opts(Transport),
                {ok, S} = Transport:connect("localhost", Port, Opts),
                C0 = rabbit_stream_core:init(0),
                C1 = test_peer_properties(Transport, S, C0),
                {CP, C2} = test_authenticate_with_conn_props(Transport, S, C1),
                ExpectedPortBin = integer_to_binary(ExpectedPort),
                ?assertMatch(#{<<"advertised_host">> := ExpectedHost,
                               <<"advertised_port">> := ExpectedPortBin},
                             CP),

                _ = test_close(Transport, S, C2),
                closed = wait_for_socket_close(Transport, S, 10)
        end,

    TestFun(gen_tcp, <<"localhost">>, get_port(gen_tcp, Config)),
    TestFun(ssl, <<"localhost">>, get_port(ssl, Config)),

    lists:foreach(
      fun(Transport) ->
              AdHost = rand_bin(),
              AdPort = rand:uniform(65535),
              {KH, KP} = case Transport of
                             gen_tcp ->
                                 {?K_AD_HOST, ?K_AD_PORT};
                             ssl ->
                                 {?K_AD_TLS_HOST, ?K_AD_TLS_PORT}
                         end,
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KH, AdHost]),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KP, AdPort]),
              TestFun(Transport, AdHost, AdPort),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KH, undefined]),
              rpc(Config, 0, application, set_env, [rabbitmq_stream, KP, undefined])
      end, [gen_tcp, ssl]),

    ok.

test_resolve_offset_spec(Config) ->
    Stream = atom_to_binary(?FUNCTION_NAME, utf8),
    Transport = gen_tcp,
    Port = get_stream_port(Config),
    Opts = [{active, false}, {mode, binary}],
    {ok, S} = Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_create_stream(Transport, S, Stream, C2),

    %% Test resolve_offset_spec on empty stream
    C4 = test_resolve_offset_spec(Transport, S, Stream, first, #{},
                                  ?RESPONSE_CODE_OK, 0, C3),
    C5 = test_resolve_offset_spec(Transport, S, Stream, last, #{},
                                  ?RESPONSE_CODE_OK, 0, C4),
    C6 = test_resolve_offset_spec(Transport, S, Stream, next, #{},
                                  ?RESPONSE_CODE_OK, 0, C5),

    %% Publish some messages
    PublisherId = 1,
    C7 = test_declare_publisher(Transport, S, PublisherId, Stream, C6),
    Body = <<"hello">>,
    C8 = test_publish_confirm(Transport, S, PublisherId, 1, Body, C7),
    C9 = test_publish_confirm(Transport, S, PublisherId, 2, Body, C8),

    %% Test resolve_offset_spec after publishing
    C10 = test_resolve_offset_spec(Transport, S, Stream, first, #{},
                                   ?RESPONSE_CODE_OK, 0, C9),
    C11 = test_resolve_offset_spec(Transport, S, Stream, last, #{},
                                   ?RESPONSE_CODE_OK, C10),
    C12 = test_resolve_offset_spec(Transport, S, Stream, next, #{},
                                   ?RESPONSE_CODE_OK, 2, C11),
    C13 = test_resolve_offset_spec(Transport, S, Stream, 0, #{},
                                   ?RESPONSE_CODE_OK, 0, C12),

    %% Test with timestamp (far future should return next offset)
    FutureTimestamp = os:system_time(millisecond) + 3600000,
    C14 = test_resolve_offset_spec(Transport, S, Stream, {timestamp, FutureTimestamp}, #{},
                                   ?RESPONSE_CODE_OK, 2, C13),

    %% Test on non-existent stream
    C15 = test_resolve_offset_spec(Transport, S, <<"non_existent_stream">>, first, #{},
                                   ?RESPONSE_CODE_STREAM_DOES_NOT_EXIST, 0, C14),

    C16 = test_delete_stream(Transport, S, Stream, C15),
    _C17 = test_close(Transport, S, C16),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

filtered_events(Config, EventType) ->
    Events = rabbit_ct_broker_helpers:rpc(Config, 0,
                                          gen_event,
                                          call,
                                          [rabbit_event, rabbit_list_test_event_handler, get_events]),
    lists:filter(fun({event, Type, _, _, _}) when Type =:= EventType ->
                         true;
                    (_) ->
                         false
                 end, Events).

consumer_offset_info(Config, ConnectionName) ->
    [[{offset, Offset},
      {offset_lag, Lag}]] = rpc(Config, 0, ?MODULE,
                                list_consumer_info, [ConnectionName, [offset, offset_lag]]),
    {Offset, Lag}.

list_consumer_info(ConnectionName, Infos) ->
    Pids = rabbit_stream:list(<<"/">>),
    [ConnPid] = lists:filter(fun(ConnectionPid) ->
                                     ConnectionPid ! {infos, self()},
                                     receive
                                         {ConnectionPid,
                                          #{<<"connection_name">> := ConnectionName}} ->
                                             true;
                                         {ConnectionPid, _ClientProperties} ->
                                             false
                                     after 1000 ->
                                               false
                                     end
                             end,
                             Pids),
    rabbit_stream_reader:consumers_info(ConnPid, Infos).

store_offset(Transport, S, Reference, Stream, Offset) ->
    StoreFrame = rabbit_stream_core:frame({store_offset, Reference, Stream, Offset}),
    ok = Transport:send(S, StoreFrame).

query_expected_offset(T, S, C, Reference, Stream, Expected) ->
    query_expected_offset(T, S, C, Reference, Stream, Expected, 10).

query_expected_offset(_, _, C, _, _, _, 0) ->
    {timeout, C};
query_expected_offset(T, S, C0, Reference, Stream, Expected, Count) ->
    case query_offset(T, S, C0, Reference, Stream) of
        {Expected, _} = R ->
            R;
        {_, C1} ->
            timer:sleep(100),
            query_expected_offset(T, S, C1, Reference, Stream, Expected, Count - 1)
    end.

query_offset(T, S, C0, Reference, Stream) ->
    QueryFrame = request({query_offset, Reference, Stream}),
    ok = T:send(S, QueryFrame),

    {Cmd, C1} = receive_commands(T, S, C0),
    {response, 1, {query_offset, _, Offset}} = Cmd,

    {Offset, C1}.

consumer_count(Config) ->
    ets_count(Config, ?TABLE_CONSUMER).

publisher_count(Config) ->
    ets_count(Config, ?TABLE_PUBLISHER).

ets_count(Config, Table) ->
    Info = rabbit_ct_broker_helpers:rpc(Config, 0, ets, info, [Table]),
    rabbit_misc:pget(size, Info).

java(Config) ->
    StreamPortNode1 = get_stream_port(Config, 0),
    StreamPortNode2 = get_stream_port(Config, 1),
    StreamPortTlsNode1 = get_stream_port_tls(Config, 0),
    StreamPortTlsNode2 = get_stream_port_tls(Config, 1),
    Node1Name = get_node_name(Config, 0),
    Node2Name = get_node_name(Config, 1),
    RabbitMqCtl = get_rabbitmqctl(Config),
    DataDir = rabbit_ct_helpers:get_config(Config, data_dir),
    MakeResult =
        rabbit_ct_helpers:make(Config, DataDir,
                               ["tests",
                                {"NODE1_STREAM_PORT=~b", [StreamPortNode1]},
                                {"NODE1_STREAM_PORT_TLS=~b",
                                 [StreamPortTlsNode1]},
                                {"NODE1_NAME=~tp", [Node1Name]},
                                {"NODE2_NAME=~tp", [Node2Name]},
                                {"NODE2_STREAM_PORT=~b", [StreamPortNode2]},
                                {"NODE2_STREAM_PORT_TLS=~b",
                                 [StreamPortTlsNode2]},
                                {"RABBITMQCTL=~tp", [RabbitMqCtl]}]),
    {ok, _} = MakeResult.

get_rabbitmqctl(Config) ->
    rabbit_ct_helpers:get_config(Config, rabbitmqctl_cmd).

get_stream_port(Config) ->
    get_stream_port(Config, 0).

get_stream_port(Config, Node) ->
    rabbit_ct_broker_helpers:get_node_config(Config, Node,
                                             tcp_port_stream).

get_stream_port_tls(Config) ->
    get_stream_port_tls(Config, 0).

get_stream_port_tls(Config, Node) ->
    rabbit_ct_broker_helpers:get_node_config(Config, Node,
                                             tcp_port_stream_tls).

get_node_name(Config) ->
    get_node_name(Config, 0).

get_node_name(Config, Node) ->
    rabbit_ct_broker_helpers:get_node_config(Config, Node, nodename).

get_port(Transport, Config) ->
  case Transport of
      gen_tcp ->
          get_stream_port(Config);
      ssl ->
          application:ensure_all_started(ssl),
          get_stream_port_tls(Config)
  end.
get_opts(Transport) ->
  case Transport of
      gen_tcp ->
          [{active, false}, {mode, binary}];
      ssl ->
          [{active, false}, {mode, binary}, {verify, verify_none}]
  end.

connect_and_authenticate(Transport, Config) ->
  Port = get_port(Transport, Config),
  Opts = get_opts(Transport),
  {ok, S} = Transport:connect("localhost", Port, Opts),
  C0 = rabbit_stream_core:init(0),
  C1 = test_peer_properties(Transport, S, C0),
  {S, test_authenticate(Transport, S, C1)}.

try_authenticate(Transport, S, C, AuthMethod, Username, Password) ->
  case AuthMethod of
    <<"PLAIN">> ->
      plain_sasl_authenticate(Transport, S, C, Username, Password);
    _ ->
      Null = 0,
      sasl_authenticate(Transport, S, C, AuthMethod, <<Null:8, Username/binary, Null:8, Password/binary>>)
  end.

test_server(Transport, Stream, Config) ->
    QName = rabbit_misc:r(<<"/">>, queue, Stream),
    Port = get_port(Transport, Config),
    Opts = get_opts(Transport),
    {ok, S} =
        Transport:connect("localhost", Port, Opts),
    C0 = rabbit_stream_core:init(0),
    C1 = test_peer_properties(Transport, S, C0),
    C2 = test_authenticate(Transport, S, C1),
    C3 = test_create_stream(Transport, S, Stream, C2),
    PublisherId = 42,
    ?assertMatch(#{publishers := 0}, get_global_counters(Config)),
    C4 = test_declare_publisher(Transport, S, PublisherId, Stream, C3),
    ?awaitMatch(#{publishers := 1}, get_global_counters(Config), ?WAIT),
    Body = <<"hello">>,
    C5 = test_publish_confirm(Transport, S, PublisherId, Body, C4),
    C6 = test_publish_confirm(Transport, S, PublisherId, Body, C5),
    SubscriptionId = 42,
    ?assertMatch(#{consumers := 0}, get_global_counters(Config)),
    C7 = test_subscribe(Transport, S, SubscriptionId, Stream, C6),
    ?awaitMatch(#{consumers := 1}, get_global_counters(Config), ?WAIT),
    CounterKeys = maps:keys(get_osiris_counters(Config)),
    %% find the counter key for the subscriber
    {value, SubKey} =
        lists:search(fun ({rabbit_stream_reader, Q, Id, _}) ->
                             Q == QName andalso Id == SubscriptionId;
                         (_) ->
                             false
                     end,
                     CounterKeys),
    C8 = test_deliver(Transport, S, SubscriptionId, 0, Body, C7),
    C8b = test_deliver(Transport, S, SubscriptionId, 1, Body, C8),

    C9 = test_unsubscribe(Transport, S, SubscriptionId, C8b),

    %% assert the counter key got removed after unsubscribe
    ?assertNot(maps:is_key(SubKey, get_osiris_counters(Config))),
    %% exchange capabilities, which says we support deliver v2
    %% the connection should adapt its deliver frame accordingly
    C10 = test_exchange_command_versions(Transport, S, C9),
    SubscriptionId2 = 43,
    C11 = test_subscribe(Transport, S, SubscriptionId2, Stream, C10),
    C12 = test_deliver_v2(Transport, S, SubscriptionId2, 0, Body, C11),
    C13 = test_deliver_v2(Transport, S, SubscriptionId2, 1, Body, C12),

    C14 = test_stream_stats(Transport, S, Stream, C13),

    C15 = test_delete_stream(Transport, S, Stream, C14),
    _C16 = test_close(Transport, S, C15),
    closed = wait_for_socket_close(Transport, S, 10),
    ok.

test_peer_properties(Transport, S, C0) ->
    test_peer_properties(Transport, S, #{}, C0).

test_peer_properties(Transport, S, Properties, C0) ->
    PeerPropertiesFrame = request({peer_properties, Properties}),
    ok = Transport:send(S, PeerPropertiesFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1, {peer_properties, ?RESPONSE_CODE_OK, _}},
                 Cmd),
    C.

test_authenticate(Transport, S, C0) ->
    tune(Transport, S,
         test_plain_sasl_authenticate(Transport, S, sasl_handshake(Transport, S, C0), <<"guest">>)).

test_authenticate_with_conn_props(Transport, S, C0) ->
    tune_with_conn_props(
      Transport, S,
      test_plain_sasl_authenticate(Transport, S, sasl_handshake(Transport, S, C0), <<"guest">>)).

test_authenticate(Transport, S, C0, Username) ->
    test_authenticate(Transport, S, C0, Username, Username).

test_authenticate(Transport, S, C0, Username, Password) ->
    tune(Transport, S,
         test_plain_sasl_authenticate(Transport, S, sasl_handshake(Transport, S, C0), Username, Password)).

sasl_handshake(Transport, S, C0) ->
    SaslHandshakeFrame = request(sasl_handshake),
    ok = Transport:send(S, SaslHandshakeFrame),
    {Cmd, C1} = receive_commands(Transport, S, C0),
    case Cmd of
        {response, _, {sasl_handshake, ?RESPONSE_CODE_OK, Mechanisms}} ->
            ?assertEqual([<<"AMQPLAIN">>, <<"ANONYMOUS">>, <<"PLAIN">>],
                         lists:sort(Mechanisms));
        _ ->
            ct:fail("invalid cmd ~tp", [Cmd])
    end,
    C1.

test_anonymous_sasl_authenticate(Transport, S, C) ->
    Res = sasl_authenticate(Transport, S, C, <<"ANONYMOUS">>, <<>>),
    expect_successful_authentication(Res).

test_plain_sasl_authenticate(Transport, S, C1, Username) ->
    test_plain_sasl_authenticate(Transport, S, C1, Username, Username).

test_plain_sasl_authenticate(Transport, S, C1, Username, Password) ->
    expect_successful_authentication(plain_sasl_authenticate(Transport, S, C1, Username, Password)).

plain_sasl_authenticate(Transport, S, C1, Username, Password) ->
    Null = 0,
    sasl_authenticate(Transport, S, C1, <<"PLAIN">>, <<Null:8, Username/binary, Null:8, Password/binary>>).

expect_successful_authentication({SaslAuth, C2} = _SaslReponse) ->
    ?assertEqual({response, 2, {sasl_authenticate, ?RESPONSE_CODE_OK}},
                 SaslAuth),
    C2.

expect_unsuccessful_authentication({SaslAuth, C2} = _SaslReponse, ExpectedError) ->
    ?assertEqual({response, 2, {sasl_authenticate, ExpectedError}},
                 SaslAuth),
    C2.

sasl_authenticate(Transport, S, C1, AuthMethod, AuthBody) ->
    SaslAuthenticateFrame = request(2, {sasl_authenticate, AuthMethod, AuthBody}),
    ok = Transport:send(S, SaslAuthenticateFrame),
    receive_commands(Transport, S, C1).

tune(Transport, S, C2) ->
    {{response, _, {open, ?RESPONSE_CODE_OK, _}}, C3} = do_tune(Transport, S, C2),
    C3.

tune_with_conn_props(Transport, S, C2) ->
    {{response, _, {open, ?RESPONSE_CODE_OK, CP}}, C3} = do_tune(Transport, S, C2),
    {CP, C3}.

do_tune(Transport, S, C2) ->
    {Tune, C3} = receive_commands(Transport, S, C2),
    {tune, ?DEFAULT_FRAME_MAX, ?DEFAULT_HEARTBEAT} = Tune,

    TuneFrame =
        rabbit_stream_core:frame({response, 0,
                                  {tune, ?DEFAULT_FRAME_MAX, 0}}),
    ok = Transport:send(S, TuneFrame),

    VirtualHost = <<"/">>,
    OpenFrame = request(3, {open, VirtualHost}),
    ok = Transport:send(S, OpenFrame),
    receive_commands(Transport, S, C3).

test_create_stream(Transport, S, Stream, C0) ->
    CreateStreamFrame = request({create_stream, Stream, #{}}),
    ok = Transport:send(S, CreateStreamFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1, {create_stream, ?RESPONSE_CODE_OK}}, Cmd),
    C.

test_delete_stream(Transport, S, Stream, C0) ->
    test_delete_stream(Transport, S, Stream, C0, true).

test_delete_stream(Transport, S, Stream, C0, false) ->
    do_test_delete_stream(Transport, S, Stream, C0);
test_delete_stream(Transport, S, Stream, C0, true) ->
    C1 = do_test_delete_stream(Transport, S, Stream, C0),
    test_metadata_update_stream_deleted(Transport, S, Stream, C1).

do_test_delete_stream(Transport, S, Stream, C0) ->
    DeleteStreamFrame = request({delete_stream, Stream}),
    ok = Transport:send(S, DeleteStreamFrame),
    {Cmd, C1} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1, {delete_stream, ?RESPONSE_CODE_OK}}, Cmd),
    C1.

test_metadata_update_stream_deleted(Transport, S, Stream, C0) ->
    {Meta, C1} = receive_commands(Transport, S, C0),
    {metadata_update, Stream, ?RESPONSE_CODE_STREAM_NOT_AVAILABLE} = Meta,
    C1.

test_declare_publisher(Transport, S, PublisherId, Stream, C0) ->
    test_declare_publisher(Transport, S, PublisherId, <<>>, Stream, C0).

test_declare_publisher(Transport, S, PublisherId, Reference, Stream, C0) ->
    DeclarePublisherFrame = request({declare_publisher,
                                     PublisherId,
                                     Reference,
                                     Stream}),
    ok = Transport:send(S, DeclarePublisherFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1, {declare_publisher, ?RESPONSE_CODE_OK}},
                 Cmd),
    C.

test_publish_confirm(Transport, S, PublisherId, Body, C0) ->
    test_publish_confirm(Transport, S, PublisherId, 1, Body, C0).

test_publish_confirm(Transport, S, PublisherId, Sequence, Body, C0) ->
    test_publish_confirm(Transport, S, publish, PublisherId, Sequence, Body,
                         publish_confirm, C0).

test_publish_confirm(Transport, S, PublishCmd, PublisherId, Body,
                     ExpectedConfirmCommand, C0) ->
    test_publish_confirm(Transport, S, PublishCmd, PublisherId, 1, Body,
                         ExpectedConfirmCommand, C0).

test_publish_confirm(Transport, S, publish = PublishCmd, PublisherId,
                     Sequence, Body,
                     ExpectedConfirmCommand, C0) ->
    BodySize = byte_size(Body),
    Messages = [<<Sequence:64, 0:1, BodySize:31, Body:BodySize/binary>>],
    PublishFrame = frame({PublishCmd, PublisherId, 1, Messages}),
    ok = Transport:send(S, PublishFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({ExpectedConfirmCommand, PublisherId, [Sequence]}, Cmd),
    C;
test_publish_confirm(Transport, S, publish_v2 = PublishCmd, PublisherId,
                     Sequence, Body,
                     ExpectedConfirmCommand, C0) ->
    BodySize = byte_size(Body),
    FilterValue = <<"foo">>,
    FilterValueSize = byte_size(FilterValue),
    Messages = [<<Sequence:64, FilterValueSize:16, FilterValue:FilterValueSize/binary,
                  0:1, BodySize:31, Body:BodySize/binary>>],
    PublishFrame = frame({PublishCmd, PublisherId, 1, Messages}),
    ok = Transport:send(S, PublishFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    case ExpectedConfirmCommand of
        publish_confirm ->
            ?assertMatch({ExpectedConfirmCommand, PublisherId, [Sequence]}, Cmd);
        publish_error ->
            ?assertMatch({ExpectedConfirmCommand, PublisherId, _, [Sequence]}, Cmd)
    end,
    C.

test_delete_publisher(Transport, Socket, PublisherId, C0) ->
    Frame = request({delete_publisher, PublisherId}),
    ok = Transport:send(Socket, Frame),
    {Cmd, C} = receive_commands(Transport, Socket, C0),
    ?assertMatch({response, 1, {delete_publisher, ?RESPONSE_CODE_OK}}, Cmd),
    C.

test_subscribe(Transport, S, SubscriptionId, Stream, C0) ->
    test_subscribe(Transport,
                   S,
                   SubscriptionId,
                   Stream,
                   #{<<"random">> => <<"thing">>},
                   ?RESPONSE_CODE_OK,
                   C0).

test_subscribe(Transport,
               S,
               SubscriptionId,
               Stream,
               SubscriptionProperties,
               ExpectedResponseCode,
               C0) ->
    test_subscribe(Transport, S, SubscriptionId, Stream, 0, 10,
                   SubscriptionProperties,
                   ExpectedResponseCode, C0).

test_subscribe(Transport,
               S,
               SubscriptionId,
               Stream,
               OffsetSpec,
               Credit,
               SubscriptionProperties,
               ExpectedResponseCode,
               C0) ->
    SubscribeFrame = request({subscribe, SubscriptionId, Stream,
                              OffsetSpec, Credit, SubscriptionProperties}),
    ok = Transport:send(S, SubscribeFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1, {subscribe, ExpectedResponseCode}}, Cmd),
    C.

test_unsubscribe(Transport, Socket, SubscriptionId, C0) ->
    UnsubscribeFrame = request({unsubscribe, SubscriptionId}),
    ok = Transport:send(Socket, UnsubscribeFrame),
    {Cmd, C} = receive_commands(Transport, Socket, C0),
    ?assertMatch({response, 1, {unsubscribe, ?RESPONSE_CODE_OK}}, Cmd),
    C.

test_deliver(Transport, S, SubscriptionId, COffset, Body, C0) ->
    {{deliver, SubscriptionId, Chunk}, C} =
        receive_commands(Transport, S, C0),
    ct:pal("test_deliver ~p", [Chunk]),
    <<5:4/unsigned,
      0:4/unsigned,
      0:8,
      1:16,
      1:32,
      _Timestamp:64,
      _Epoch:64,
      COffset:64,
      _Crc:32,
      _DataLength:32,
      _TrailerLength:32,
      _ReservedBytes:32,
      0:1,
      BodySize:31/unsigned,
      Body:BodySize/binary>> =
        Chunk,
    C.

test_deliver_v2(Transport, S, SubscriptionId, COffset, Body, C0) ->
    {{deliver_v2, SubscriptionId, _CommittedOffset, Chunk}, C} =
        receive_commands(Transport, S, C0),
    ct:pal("test_deliver_v2 ~p", [Chunk]),
    <<5:4/unsigned,
      0:4/unsigned,
      0:8,
      1:16,
      1:32,
      _Timestamp:64,
      _Epoch:64,
      COffset:64,
      _Crc:32,
      _DataLength:32,
      _TrailerLength:32,
      _ReservedBytes:32,
      0:1,
      BodySize:31/unsigned,
      Body:BodySize/binary>> =
        Chunk,
    C.

test_exchange_command_versions(Transport, S, C0) ->
    ExFrame = request({exchange_command_versions, [{deliver, ?VERSION_1, ?VERSION_2}]}),
    ok = Transport:send(S, ExFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1,
                  {exchange_command_versions, ?RESPONSE_CODE_OK,
                   [{declare_publisher, _, _} | _]}},
                 Cmd),
    {response, 1, {exchange_command_versions, ?RESPONSE_CODE_OK, Versions}} = Cmd,
    ?assert(lists:member({subscribe, ?VERSION_1, ?VERSION_2}, Versions)),
    ?assert(lists:member({credit, ?VERSION_1, ?VERSION_2}, Versions)),
    C.

test_stream_stats(Transport, S, Stream, C0) ->
    SIFrame = request({stream_stats, Stream}),
    ok = Transport:send(S, SIFrame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1,
                  {stream_stats, ?RESPONSE_CODE_OK,
                   #{<<"first_chunk_id">> := 0,
                     <<"committed_chunk_id">> := 1,
                     <<"last_chunk_id">> := 1,
                     <<"committed_offset">> := 1}}},
                 Cmd),
    C.

test_resolve_offset_spec(Transport, S, Stream, OffsetSpec, Properties,
                         ExpectedResponseCode, C0) ->
    Frame = request({resolve_offset_spec, Stream, OffsetSpec, Properties}),
    ok = Transport:send(S, Frame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1, {resolve_offset_spec, ExpectedResponseCode,
                                ?OFFSET_TYPE_OFFSET, _}},
                 Cmd),
    C.

test_resolve_offset_spec(Transport, S, Stream, OffsetSpec, Properties,
                         ExpectedResponseCode, ExpectedOffset, C0) ->
    Frame = request({resolve_offset_spec, Stream, OffsetSpec, Properties}),
    ok = Transport:send(S, Frame),
    {Cmd, C} = receive_commands(Transport, S, C0),
    ?assertMatch({response, 1, {resolve_offset_spec, ExpectedResponseCode,
                                ?OFFSET_TYPE_OFFSET, ExpectedOffset}},
                 Cmd),
    C.

test_close(Transport, S, C0) ->
    CloseReason = <<"OK">>,
    CloseFrame = request({close, ?RESPONSE_CODE_OK, CloseReason}),
    ok = Transport:send(S, CloseFrame),
    {{response, 1, {close, ?RESPONSE_CODE_OK}}, C} =
        receive_commands(Transport, S, C0),
    C.

wait_for_socket_close(S, Attempt) ->
    wait_for_socket_close(gen_tcp, S, Attempt).

wait_for_socket_close(_Transport, _S, 0) ->
    not_closed;
wait_for_socket_close(Transport, S, Attempt) ->
    case Transport:recv(S, 0, 1000) of
        {error, timeout} ->
            wait_for_socket_close(Transport, S, Attempt - 1);
        {error, closed} ->
            closed
    end.


receive_commands(S, C) ->
    receive_commands(gen_tcp, S, C).

receive_commands(Transport, S, C) ->
   stream_test_utils:receive_stream_commands(Transport, S, C).

get_osiris_counters(Config) ->
    rabbit_ct_broker_helpers:rpc(Config,
                                 0,
                                 osiris_counters,
                                 overview,
                                 []).

get_global_counters(Config) ->
    maps:get(#{protocol => stream},
             rabbit_ct_broker_helpers:rpc(Config,
                                          0,
                                          rabbit_global_counters,
                                          overview,
                                          [])).

request(Cmd) ->
    request(1, Cmd).

request(CorrId, Cmd) ->
    rabbit_stream_core:frame({request, CorrId, Cmd}).

rand_bin() ->
    base64:encode(rand:bytes(20)).

generate_log(MsgSize, MsgsPerChunk, NumMessages, Directory) ->
    Body = binary:copy(<<"a">>, MsgSize),
    Data = #'v1_0.data'{content = Body},
    Bin = amqp10_framing:encode_bin(Data),
    osiris_log:generate_log(Bin, MsgsPerChunk, NumMessages, Directory).
