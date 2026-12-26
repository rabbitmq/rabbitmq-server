%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(quorum_queue_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include_lib("rabbit/src/rabbit_fifo.hrl").

-import(amqp_utils,
        [init/1,
         init/2,
         close/1,
         wait_for_credit/1,
         wait_for_accepts/1,
         detach_link_sync/1]).

-import(queue_utils, [wait_for_messages_ready/3,
                      wait_for_messages_pending_ack/3,
                      wait_for_messages_total/3,
                      wait_for_messages/2,
                      dirty_query/3,
                      ra_name/1]).

-import(clustering_utils, [
                           assert_cluster_status/2,
                           assert_clustered/1
                          ]).

-compile([nowarn_export_all, export_all]).


-define(NET_TICKTIME_S, 5).
-define(DEFAULT_AWAIT, 10_000).
-define(TIMEOUT, 30_000).

suite() ->
    [{timetrap, 5 * 60_000}].

all() ->
    [
      {group, single_node},
      {group, unclustered},
      {group, clustered}
    ].

groups() ->
    [
     {single_node, [], all_tests() ++
                       memory_tests() ++
                       [node_removal_is_quorum_critical,
                        format]},
     {unclustered, [], [
                        {uncluster_size_2, [], [add_member]}
                       ]},
     {clustered, [], [
                      {cluster_size_2, [], [add_member_2,
                                            add_member_not_running,
                                            add_member_classic,
                                            add_member_wrong_type,
                                            add_member_already_a_member,
                                            add_member_not_found,
                                            delete_member_not_running,
                                            delete_member_classic,
                                            delete_member_wrong_type,
                                            delete_member_queue_not_found,
                                            delete_member,
                                            delete_member_not_a_member,
                                            delete_member_member_already_deleted,
                                            long_name_member_management,
                                            shrink_once_stable_after_grow,
                                            node_removal_is_quorum_critical,
                                            declare_elects_leader_without_election_timeout]
                       ++ memory_tests()},
                      {cluster_size_3, [], [
                                            cleanup_data_dir,
                                            declare_with_leftover_members,
                                            report_members_exist,
                                            declare_with_terminating_member,
                                            delete_when_leader_exits,
                                            declare_when_leader_exits,
                                            delete_during_declare,
                                            stale_declare_keeps_redeclared_queue,
                                            stale_declare_with_older_ra_keeps_redeclared_queue,
                                            declare_cluster_not_formed,
                                            add_member_when_cluster_deleted,
                                            add_member_keeps_member_when_outcome_unknown,
                                            add_member_with_leftover_member,
                                            stale_add_member_keeps_member,
                                            boot_deletes_leftover_members,
                                            cleanup_data_dir_needs_metadata_store,
                                            channel_handles_ra_event,
                                            declare_during_node_down,
                                            projection_timeout_cleanup,
                                            simple_confirm_availability_on_leader_change,
                                            publishing_to_unavailable_queue,
                                            confirm_availability_on_leader_change,
                                            recover_from_single_failure,
                                            recover_missing_member_machine_version,
                                            add_member_machine_version,
                                            recover_from_multiple_failures,
                                            leadership_takeover,
                                            leader_health_check_node_without_replica,
                                            leader_health_check_member_down,
                                            delete_declare,
                                            delete_member_during_node_down,
                                            delete_while_publishing,
                                            delete_ra_cluster_already_shutting_down,
                                            concurrent_vhost_delete_with_quorum_queue,
                                            metrics_cleanup_on_leadership_takeover,
                                            metrics_cleanup_on_leader_crash,
                                            consume_in_minority,
                                            get_in_minority,
                                            reject_after_leader_transfer,
                                            delete_members,
                                            rebalance,
                                            node_removal_is_not_quorum_critical,
                                            leader_locator_client_local,
                                            leader_locator_balanced,
                                            leader_locator_balanced_maintenance,
                                            leader_locator_balanced_random_maintenance,
                                            leader_locator_policy,
                                            status,
                                            status_noproc,
                                            format,
                                            add_member_2,
                                            single_active_consumer_priority_take_over,
                                            single_active_consumer_priority_take_over_return,
                                            single_active_consumer_priority_take_over_requeue,
                                            single_active_consumer_priority,
                                            force_shrink_members_to_local_member,
                                            force_all_queues_shrink_member_to_current_member,
                                            force_vhost_queues_shrink_member_to_current_member,
                                            force_checkpoint_on_queue,
                                            force_checkpoint,
                                            recovery_checkpoint,
                                            policy_repair,
                                            policy_repair_delivery_limit,
                                            repair_metadata_nodes_list_to_map,
                                            repair_metadata_nodes_added_member,
                                            repair_metadata_nodes_removed_member,
                                            repair_metadata_nodes_added_removed_member,
                                            gh_12635,
                                            replica_states,
                                            restart_after_queue_reincarnation,
                                            no_messages_after_queue_reincarnation,
                                            consumer_message_is_delevered_after_snapshot,
                                            mixed_version_local_queries
                                           ]
                       ++ deleting_state_tests()
                       ++ all_tests()},
                      {cluster_size_5, [], [start_queue,
                                            start_queue_concurrent,
                                            quorum_cluster_size_3,
                                            quorum_cluster_size_7,
                                            node_removal_is_not_quorum_critical,
                                            select_nodes_with_least_replicas,
                                            select_nodes_with_least_replicas_node_down,
                                            subscribe_from_each,
                                            grow_queue


                                           ]},
                      {clustered_with_partitions, [],
                       [
                        partitioned_publisher,
                        redeclare_after_partial_delete,
                        delete_redeclared_deletes_leftovers,
                        declare_after_partial_delete_and_heal,
                        delete_during_add_member,
                        delete_during_remove_member,
                        redeclare_small_group_partitioned_size_1,
                        redeclare_small_group_partitioned_size_3,
                        redeclare_after_committed_partial_delete,
                        reconnect_consumer_and_publish,
                        reconnect_consumer_and_wait,
                        reconnect_consumer_and_wait_channel_down
                       ]},
                      enable_deleting_state,
                      stale_declare_without_uids_keeps_members,
                      concurrent_add_member_without_uids
                     ]}
    ].

deleting_state_tests() ->
    [delete_while_being_deleted,
     concurrent_deletes,
     stale_delete_after_redeclare,
     declare_finishes_delete,
     vhost_delete_finishes_delete,
     delete_with_hanging_member_node,
     delete_after_owner_node_restart,
     deleting_survives_leader_change,
     deleting_queue_is_not_routed].

all_tests() ->
    [
     declare_args,
     declare_invalid_properties,
     declare_server_named,
     declare_invalid_arg_1,
     declare_invalid_arg_2,
     declare_invalid_arg_3,
     declare_invalid_consumer_timeout,
     declare_invalid_consumer_disconnected_timeout,
     declare_invalid_acquired_limit,
     relaxed_argument_equivalence_checks_on_qq_redeclare,
     consume_invalid_arg_1,
     consume_invalid_arg_2,
     decorator_added_to_idle_queue_is_notified,
     consume_invalid_consumer_timeout_negative,
     consume_invalid_consumer_timeout_wrong_type,
     start_queue,
     long_name,
     stop_queue,
     restart_queue,
     restart_all_types,
     stop_start_rabbit_app,
     publish_and_restart,
     subscribe_should_fail_when_global_qos_true,
     dead_letter_to_classic_queue,
     dead_letter_with_memory_limit,
     dead_letter_to_quorum_queue,
     dead_letter_from_classic_to_quorum_queue,
     dead_letter_policy,
     at_most_once_dead_letter_order_maxlen,
     at_most_once_dead_letter_order_rejected,
     at_most_once_dead_letter_order_delivery_limit_channel_closed,
     at_most_once_dead_letter_order_delivery_limit_modified_outcome,
     at_most_once_dead_letter_order_expired,
     cleanup_queue_state_on_channel_after_publish,
     cleanup_queue_state_on_channel_after_subscribe,
     sync_queue,
     cancel_sync_queue,
     idempotent_recover,
     server_system_recover,
     vhost_with_quorum_queue_is_deleted,
     vhost_with_default_queue_type_declares_quorum_queue,
     node_wide_default_queue_type_declares_quorum_queue,
     delete_immediately_by_resource,
     consume_redelivery_count,
     subscribe_redelivery_count,
     message_bytes_metrics,
     queue_length_limit_drop_head,
     queue_length_limit_reject_publish,
     queue_length_limit_policy_cleared,
     queue_length_limit_policy_reject_publish_to_drop_head,
     subscribe_redelivery_limit,
     subscribe_redelivery_limit_disable,
     subscribe_redelivery_limit_many,
     subscribe_redelivery_policy,
     delivery_limit_policy_update,
     subscribe_redelivery_limit_with_dead_letter,
     acquired_limit_nack,
     acquired_limit_policy,
     purge,
     consumer_metrics,
     invalid_policy,
     pre_existing_invalid_policy,
     delete_if_empty,
     delete_if_unused,
     queue_ttl,
     peek,
     oldest_entry_timestamp,
     peek_with_wrong_queue_type,
     message_ttl,
     message_ttl_policy,
     per_message_ttl,
     per_message_ttl_mixed_expiry,
     per_message_ttl_expiration_too_high,
     consumer_priorities,
     cancel_consumer_gh_3729,
     cancel_consumer_gh_12424,
     queue_declare_passive_consumer_count,
     cancel_and_consume_with_same_tag,
     single_active_cancel_and_consume_with_same_tag,
     validate_messages_on_queue,
     amqpl_headers,
     priority_queue_fifo,
     priority_queue_2_1_ratio,
     requeue_multiple_true,
     requeue_multiple_false,
     subscribe_from_each,
     dont_leak_file_handles,
     leader_health_check,
     consumer_timeout,
     consumer_disconnected_timeout_queue_arg,
     consumer_disconnected_timeout_policy,
     consumer_disconnected_timeout_global,
     delayed_retry_disabled,
     delayed_retry_all,
     delayed_retry_failed,
     delayed_retry_returned,
     delayed_retry_backoff,
     delayed_retry_explicit_delivery_time,
     delayed_retry_counts_towards_limit,
     delivery_time_counts_towards_limit,
     delivery_time_on_publish,
     delivery_time_on_publish_amqpl
    ].

memory_tests() ->
    [
     memory_alarm_rolls_wal,
     reclaim_memory_with_wrong_queue_type
    ].

-define(SUPNAME, ra_server_sup_sup).
%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config0) ->
    {ok, _} = application:ensure_all_started(amqp10_client),
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:merge_app_env(
                Config0, {rabbit, [{quorum_tick_interval, 256},
                                   %% Remove when transient_nonexcl_queues is removed entirely
                                   %% and fix the relevant tests.
                                   {permit_deprecated_features, #{transient_nonexcl_queues => true}}]}),
    rabbit_ct_helpers:run_setup_steps(Config1, []).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(clustered, Config) ->
    rabbit_ct_helpers:set_config(Config, [{rmq_nodes_clustered, true}]);
init_per_group(unclustered, Config) ->
    rabbit_ct_helpers:set_config(Config, [{rmq_nodes_clustered, false}]);
init_per_group(clustered_with_partitions, Config0) ->
    Config1 = rabbit_ct_helpers:run_setup_steps(
               Config0,
               [fun rabbit_ct_broker_helpers:configure_dist_proxy/1]),
    Config2 = rabbit_ct_helpers:set_config(Config1,
                                           [{net_ticktime, ?NET_TICKTIME_S}]),
    Config2;
init_per_group(single_node = Group, Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "single node groups do not exercise mixed versions"};
        false ->
            init_per_group1(Group, Config)
    end;
init_per_group(Group, Config) ->
    init_per_group1(Group, Config).

init_per_group1(Group, Config) ->
    ClusterSize = case Group of
                      single_node -> 1;
                      uncluster_size_2 -> 2;
                      cluster_size_2 -> 2;
                      cluster_size_3 -> 3;
                      cluster_size_5 -> 5
                  end,
    %% Remove when global_qos/transient_nonexcl_queues is removed entirely.
    Config0 = rabbit_ct_helpers:merge_app_env(
                Config,
                {rabbit,
                 [{permit_deprecated_features, #{global_qos => true,
                                                 transient_nonexcl_queues => true}}]}),
    Config1 = rabbit_ct_helpers:set_config(Config0,
                                           [{rmq_nodes_count, ClusterSize},
                                            {rmq_nodename_suffix, Group},
                                            {tcp_ports_base, {skip_n_nodes, ClusterSize}},
                                            {net_ticktime, ?NET_TICKTIME_S}
                                           ]),
    Ret = rabbit_ct_helpers:run_steps(Config1,
                                      [fun merge_app_env/1 ] ++
                                      rabbit_ct_broker_helpers:setup_steps()),
    case Ret of
        {skip, _} ->
            Ret;
        Config2 ->
            ok = rabbit_ct_broker_helpers:rpc(
                   Config2, 0, application, set_env,
                   [rabbit, channel_tick_interval, 100]),
            Config2
    end.

end_per_group(clustered, Config) ->
    Config;
end_per_group(unclustered, Config) ->
    Config;
end_per_group(clustered_with_partitions, Config) ->
    Config;
end_per_group(_, Config) ->
    rabbit_ct_helpers:run_steps(Config,
                                rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) when Testcase == partitioned_publisher;
                                         Testcase == redeclare_after_partial_delete;
                                         Testcase == delete_redeclared_deletes_leftovers;
                                         Testcase == declare_after_partial_delete_and_heal;
                                         Testcase == delete_during_add_member;
                                         Testcase == delete_during_remove_member;
                                         Testcase == redeclare_small_group_partitioned_size_1;
                                         Testcase == redeclare_small_group_partitioned_size_3;
                                         Testcase == redeclare_after_committed_partial_delete;
                                         Testcase == reconnect_consumer_and_publish;
                                         Testcase == reconnect_consumer_and_wait;
                                         Testcase == reconnect_consumer_and_wait_channel_down ->
    Config1 = rabbit_ct_helpers:testcase_started(Config, Testcase),
    Q = rabbit_data_coercion:to_binary(Testcase),
    ClusterSize = partitioned_cluster_size(Testcase),
    Config2 = rabbit_ct_helpers:set_config(Config1,
                                           [{rmq_nodes_count, ClusterSize},
                                            {rmq_nodename_suffix, Testcase},
                                            {tcp_ports_base, {skip_n_nodes, ClusterSize}},
                                            {queue_name, Q},
                                            {alt_queue_name, <<Q/binary, "_alt">>}
                                           ]),
    Config3 = rabbit_ct_helpers:run_steps(
      Config2,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()),
    %% Set a shorter consumer_disconnected_timeout for partition tests
    %% so messages are returned to the queue quickly after partition
    [ok = rabbit_ct_broker_helpers:rpc(
            Config3, N, application, set_env,
            [rabbit, consumer_disconnected_timeout, 5000])
     || N <- lists:seq(0, ClusterSize - 1)],
    Config3;
init_per_testcase(enable_deleting_state = Testcase, Config) ->
    init_per_testcase_without(Testcase, Config, [quorum_queue_deleting_state]);
init_per_testcase(Testcase, Config)
  when Testcase =:= stale_declare_without_uids_keeps_members orelse
       Testcase =:= concurrent_add_member_without_uids ->
    init_per_testcase_without(Testcase, Config,
                              [track_qq_members_uids,
                               quorum_queue_deleting_state]);
init_per_testcase(T, Config)
  when T =:= leader_locator_balanced orelse
       T =:= leader_locator_policy ->
    Vsn0 = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_fifo, version, []),
    Vsn1 = rabbit_ct_broker_helpers:rpc(Config, 1, rabbit_fifo, version, []),
    case Vsn0 =:= Vsn1 of
        true ->
            Config1 = rabbit_ct_helpers:testcase_started(Config, T),
            Q = rabbit_data_coercion:to_binary(T),
            Config2 = rabbit_ct_helpers:set_config(
                        Config1, [{queue_name, Q},
                                  {alt_queue_name, <<Q/binary, "_alt">>},
                                  {alt_2_queue_name, <<Q/binary, "_alt_2">>}]),
            rabbit_ct_helpers:run_steps(Config2,
                                        rabbit_ct_client_helpers:setup_steps());
        false ->
            {skip, "machine versions must be the same for desired leader location to work"}
    end;
init_per_testcase(Testcase, Config) ->
    IsMixed = rabbit_ct_helpers:is_mixed_versions(),
    SameKhepriMacVers = (
      rabbit_ct_broker_helpers:do_nodes_run_same_ra_machine_version(
        Config, khepri_machine)),
    NoDeletingState = (
      lists:member(Testcase, [restart_after_queue_reincarnation
                              | deleting_state_tests()]) andalso
      not rabbit_ct_broker_helpers:is_feature_flag_enabled(
            Config, quorum_queue_deleting_state)),
    NoUIds = (
      lists:member(Testcase, [declare_with_leftover_members,
                              declare_with_terminating_member,
                              delete_during_declare,
                              stale_declare_keeps_redeclared_queue,
                              stale_declare_with_older_ra_keeps_redeclared_queue,
                              add_member_with_leftover_member]) andalso
      not rabbit_ct_broker_helpers:is_feature_flag_enabled(
            Config, track_qq_members_uids)),
    NoRabbitMQ500 = (
      Testcase =:= policy_repair_delivery_limit andalso
      not rabbit_ct_broker_helpers:is_feature_flag_enabled(
            Config, 'rabbitmq_5.0.0')),
    case Testcase of
        leader_locator_balanced_random_maintenance when IsMixed ->
            {skip, "leader_locator_balanced_random_maintenance isn't mixed "
             "versions compatible"};
        leader_health_check_node_without_replica when IsMixed ->
            {skip, "leader_health_check_node_without_replica isn't mixed "
             "versions compatible"};
        single_active_cancel_and_consume_with_same_tag when IsMixed ->
            {skip, "single_active_cancel_and_consume_with_same_tag needs "
             "quorum queue machine version 10"};
        queue_length_limit_policy_reject_publish_to_drop_head when IsMixed ->
            {skip, "queue_length_limit_policy_reject_publish_to_drop_head "
             "needs quorum queue machine version 10"};
        leadership_takeover when not SameKhepriMacVers ->
            {skip, "leadership_takeover will fail with a mix of Khepri state "
             "machine versions"};
        _ when NoDeletingState ->
            {skip, "requires the quorum_queue_deleting_state feature flag"};
        _ when NoUIds ->
            {skip, "requires the track_qq_members_uids feature flag"};
        _ when NoRabbitMQ500 ->
            {skip, "requires the rabbitmq_5.0.0 feature flag"};
        _ ->
            Config1 = rabbit_ct_helpers:testcase_started(Config, Testcase),
            rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, delete_queues, []),
            Q = rabbit_data_coercion:to_binary(Testcase),
            Config2 = rabbit_ct_helpers:set_config(Config1,
                                                   [{queue_name, Q},
                                                    {alt_queue_name, <<Q/binary, "_alt">>},
                                                    {alt_2_queue_name, <<Q/binary, "_alt_2">>}
                                                   ]),
            rabbit_ct_helpers:run_steps(Config2, rabbit_ct_client_helpers:setup_steps())
    end.

init_per_testcase_without(Testcase, Config, FeatureFlags) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "older nodes fail to boot when told to skip a feature "
             "flag they do not know"};
        false ->
            init_per_testcase_without1(Testcase, Config, FeatureFlags)
    end.

init_per_testcase_without1(Testcase, Config, FeatureFlags) ->
    Config1 = rabbit_ct_helpers:testcase_started(Config, Testcase),
    Config2 = rabbit_ct_helpers:set_config(
                Config1, [{rmq_nodes_count, 3},
                          {rmq_nodename_suffix, Testcase},
                          {tcp_ports_base, {skip_n_nodes, 3}},
                          {queue_name, rabbit_data_coercion:to_binary(Testcase)}]),
    Config3 = rabbit_ct_helpers:merge_app_env(
                Config2,
                {rabbit, [{forced_feature_flags_on_init,
                           {rel, [], FeatureFlags}}]}),
    rabbit_ct_helpers:run_steps(
      Config3,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

partitioned_cluster_size(redeclare_small_group_partitioned_size_3) -> 5;
partitioned_cluster_size(delete_during_remove_member) -> 5;
partitioned_cluster_size(redeclare_after_committed_partial_delete) -> 5;
partitioned_cluster_size(_) -> 3.

merge_app_env(Config) ->
    rabbit_ct_helpers:merge_app_env(
      rabbit_ct_helpers:merge_app_env(Config,
                                      {rabbit, [{core_metrics_gc_interval, 100}]}),
      {ra, [{min_wal_roll_over_interval, 30000}]}).

end_per_testcase(Testcase, Config) when Testcase == partitioned_publisher;
                                        Testcase == redeclare_after_partial_delete;
                                        Testcase == delete_redeclared_deletes_leftovers;
                                        Testcase == declare_after_partial_delete_and_heal;
                                        Testcase == delete_during_add_member;
                                        Testcase == delete_during_remove_member;
                                        Testcase == redeclare_small_group_partitioned_size_1;
                                        Testcase == redeclare_small_group_partitioned_size_3;
                                        Testcase == redeclare_after_committed_partial_delete;
                                        Testcase == reconnect_consumer_and_publish;
                                        Testcase == reconnect_consumer_and_wait;
                                        Testcase == reconnect_consumer_and_wait_channel_down;
                                        Testcase == enable_deleting_state;
                                        Testcase == stale_declare_without_uids_keeps_members;
                                        Testcase == concurrent_add_member_without_uids ->
    Config1 = rabbit_ct_helpers:run_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()),
    rabbit_ct_helpers:testcase_finished(Config1, Testcase);
end_per_testcase(decorator_added_to_idle_queue_is_notified = Testcase,
                 Config) ->
    _ = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_queue_decorator,
                                     unregister, [<<"dummy">>]),
    _ = rabbit_ct_broker_helpers:rpc_all(Config, dummy_queue_decorator,
                                         clear_target, []),
    Config1 = rabbit_ct_helpers:run_steps(
                Config,
                rabbit_ct_client_helpers:teardown_steps()),
    rabbit_ct_helpers:testcase_finished(Config1, Testcase);
end_per_testcase(leader_health_check_member_down = Testcase, Config) ->
    RaName = ra_name(?config(queue_name, Config)),
    _ = [rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, restart_server,
                                      [{RaName, S}], 30_000)
         || S <- rabbit_ct_broker_helpers:get_node_configs(Config, nodename)],
    Config1 = rabbit_ct_helpers:run_steps(
                Config,
                rabbit_ct_client_helpers:teardown_steps()),
    rabbit_ct_helpers:testcase_finished(Config1, Testcase);
end_per_testcase(Testcase, Config) ->
    % catch delete_queues(),
    Config1 = rabbit_ct_helpers:run_steps(
                Config,
                rabbit_ct_client_helpers:teardown_steps()),
    rabbit_ct_helpers:testcase_finished(Config1, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

declare_args(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    LQ = ?config(queue_name, Config),
    declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                     {<<"x-max-length">>, long, 2000},
                     {<<"x-max-length-bytes">>, long, 2000}]),
    assert_queue_type(Server, LQ, rabbit_quorum_queue),

    DQ = <<"classic-declare-args-q">>,
    declare(Ch, DQ, [{<<"x-queue-type">>, longstr, <<"classic">>}]),
    assert_queue_type(Server, DQ, rabbit_classic_queue),

    DQ2 = <<"classic-q2">>,
    declare(Ch, DQ2),
    assert_queue_type(Server, DQ2, rabbit_classic_queue).

declare_invalid_properties(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    LQ = ?config(queue_name, Config),

    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       amqp_channel:call(
         rabbit_ct_client_helpers:open_channel(Config, Server),
         #'queue.declare'{queue     = LQ,
                          auto_delete = true,
                          durable   = true,
                          arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]})),
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       amqp_channel:call(
         rabbit_ct_client_helpers:open_channel(Config, Server),
         #'queue.declare'{queue     = LQ,
                          exclusive = true,
                          durable   = true,
                          arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]})),
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       amqp_channel:call(
         rabbit_ct_client_helpers:open_channel(Config, Server),
         #'queue.declare'{queue     = LQ,
                          durable   = false,
                          arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]})).

declare_server_named(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       declare(rabbit_ct_client_helpers:open_channel(Config, Server),
               <<"">>, [{<<"x-queue-type">>, longstr, <<"quorum">>}])).

declare_invalid_arg_1(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ExpectedError = <<"PRECONDITION_FAILED - invalid arg 'x-queue-mode' for queue "
                      "'declare_invalid_arg_1' in vhost '/' of queue type rabbit_quorum_queue">>,
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, ExpectedError}}, _},
       declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                       %% only available in classic queues
                       {<<"x-queue-mode">>, longstr, <<"default">>}])).

declare_invalid_arg_2(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ExpectedError = <<"PRECONDITION_FAILED - invalid arg 'x-queue-type' for queue 'declare_invalid_arg_2'"
                      " in vhost '/': \"unsupported queue type 'fake-queue-type'\"">>,
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, ExpectedError}}, _},
       declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"fake-queue-type">>}])).

declare_invalid_arg_3(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ExpectedError = <<"PRECONDITION_FAILED - invalid arg 'x-max-length' for queue 'declare_invalid_arg_3'"
                      " in vhost '/': {value_negative,-5}">>,
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, ExpectedError}}, _},
       declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                       {<<"x-max-length">>, long, -5}])).

declare_invalid_consumer_timeout(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                       {<<"x-consumer-timeout">>, long, -1}])).

declare_invalid_consumer_disconnected_timeout(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                       {<<"x-consumer-disconnected-timeout">>, long, -1}])).

declare_invalid_acquired_limit(Config) ->
    check_quorum_queues_v10_compat(Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                       {<<"x-acquired-limit">>, long, -1}])).


relaxed_argument_equivalence_checks_on_qq_redeclare(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                      [rabbit, quorum_relaxed_checks_on_redeclaration, true]),
    Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    VHost = <<"redeclarevhost">>,
    User = ?config(rmq_username, Config),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, Node, VHost, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Node, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    Q = atom_to_binary(?FUNCTION_NAME, utf8),

    %% Declare a quorum queue
    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                 {<<"x-expires">>, long, 1000}])),

    %% re-declare it as a classic queue, which is OK on this node because we've opted in
    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"classic">>},
                                 {<<"x-expires">>, long, 1000}])),
    %% re-declare it as classic queue with classic only arguments ignored: OK
    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"classic">>},
                                 {<<"x-max-priority">>, byte, 5},
                                 {<<"x-expires">>, long, 1000}])),
    %% re-declare it as a classic queue, with shared arguments not part of original queue: this should fail
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"classic">>},
                       {<<"x-message-ttl">>, long, 5},
                       {<<"x-expires">>, long, 1000}])),

    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                      [rabbit, quorum_relaxed_checks_on_redeclaration, false]),
    ok.

consume_invalid_arg_1(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ExpectedError = <<"PRECONDITION_FAILED - invalid arg 'x-stream-offset' for queue "
                      "'consume_invalid_arg_1' in vhost '/' of queue type rabbit_quorum_queue">>,
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, ExpectedError}}, _},
       amqp_channel:subscribe(Ch, #'basic.consume'{
                                     queue = Q,
                                     arguments = [{<<"x-stream-offset">>, longstr, <<"last">>}],
                                     no_ack = false,
                                     consumer_tag = <<"ctag">>},
                              self())).

consume_invalid_arg_2(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ExpectedError = <<"PRECONDITION_FAILED - invalid arg 'x-priority' for queue 'consume_invalid_arg_2'"
                      " in vhost '/': \"expected integer, got longstr\"">>,
    ?assertExit(
       {{shutdown, {server_initiated_close, 406, ExpectedError}}, _},
       amqp_channel:subscribe(Ch, #'basic.consume'{
                                     queue = Q,
                                     arguments = [{<<"x-priority">>, longstr, <<"important">>}],
                                     no_ack = false,
                                     consumer_tag = <<"ctag">>},
                              self())).

decorator_added_to_idle_queue_is_notified(Config) ->
    check_quorum_queues_v9_compat(Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    QName = rabbit_misc:r(<<"/">>, queue, Q),
    subscribe(Ch, Q, false),
    _ = rabbit_ct_broker_helpers:rpc_all(Config, dummy_queue_decorator,
                                         set_target, [QName, self()]),
    %% `rabbit_queue_decorator:register/2` updates the queue record but
    %% applies no command to the queue, so only a tick can notify the decorator.
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_queue_decorator,
                                      register, [<<"dummy">>, dummy_queue_decorator]),
    receive
        {dummy_queue_decorator, QName, MaxActivePriority, IsEmpty} ->
            ?assertEqual({0, true}, {MaxActivePriority, IsEmpty})
    after 30_000 ->
            ct:fail(decorator_not_notified)
    end.

consume_invalid_consumer_timeout_negative(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       amqp_channel:subscribe(Ch, #'basic.consume'{
                                     queue = Q,
                                     arguments = [{<<"x-consumer-timeout">>, long, -1}],
                                     no_ack = false,
                                     consumer_tag = <<"ctag">>},
                              self())).

consume_invalid_consumer_timeout_wrong_type(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),

    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ?assertExit(
       {{shutdown, {server_initiated_close, 406, _}}, _},
       amqp_channel:subscribe(Ch, #'basic.consume'{
                                     queue = Q,
                                     arguments = [{<<"x-consumer-timeout">>, longstr, <<"never">>}],
                                     no_ack = false,
                                     consumer_tag = <<"ctag">>},
                              self())).

start_queue(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    LQ = ?config(queue_name, Config),
    Children = length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),

    ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                 declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% Check that the application and one ra node are up
    ?awaitMatch({ra, _, _},
                lists:keyfind(ra, 1,
                              rpc:call(Server, application, which_applications, [])),
                ?DEFAULT_AWAIT),
    Expected = Children + 1,
    ?awaitMatch(Expected,
                length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),
                ?DEFAULT_AWAIT),

    %% Test declare an existing queue
    ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                 declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% Test declare with same arguments
    ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                 declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% Test declare an existing queue with different arguments
    ?assertExit(_, declare(Ch, LQ, [])),

    %% Check that the application and process are still up
    ?assertMatch({ra, _, _}, lists:keyfind(ra, 1,
                                           rpc:call(Server, application, which_applications, []))),
    ?assertMatch(Expected,
                 length(rpc:call(Server, supervisor, which_children, [?SUPNAME]))),

    ok.


long_name(Config) ->
    Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    %% 64 + chars
    VHost = <<"long_name_vhost____________________________________">>,
    QName = atom_to_binary(?FUNCTION_NAME, utf8),
    User = ?config(rmq_username, Config),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, Node, VHost, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Node,
                                                              VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    %% long name
    LongName = binary:copy(QName, 240 div byte_size(QName)),
    ?assertEqual({'queue.declare_ok', LongName, 0, 0},
                 declare(Ch, LongName,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ok.

start_queue_concurrent(Config) ->
    Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    LQ = ?config(queue_name, Config),
    Self = self(),
    [begin
         _ = spawn_link(fun () ->
                                {Conn, Ch} = rabbit_ct_client_helpers:open_connection_and_channel(Config, Server),
                                %% Test declare an existing queue
                                ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                                             declare(Ch, LQ,
                                                     [{<<"x-queue-type">>,
                                                       longstr,
                                                       <<"quorum">>}])),
                                timer:sleep(100),
                                rabbit_ct_client_helpers:close_connection_and_channel(Conn, Ch),
                                Self ! {done, Server}
                        end)
     end || Server <- Servers],

    [begin
         receive {done, Server} -> ok
         after ?TIMEOUT -> exit({await_done_timeout, Server})
         end
     end || Server <- Servers],


    ok.

quorum_cluster_size_3(Config) ->
    quorum_cluster_size_x(Config, 3, 3).

quorum_cluster_size_7(Config) ->
    quorum_cluster_size_x(Config, 7, 5).

quorum_cluster_size_x(Config, Max, Expected) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, Max}])),
    ?awaitMatch({ok, Members, _} when length(Members) == Expected,
                ra:members({RaName, Server}),
                ?DEFAULT_AWAIT),
    ?awaitMatch(MembersQ when length(MembersQ) == Expected,
                begin
                    Info = rpc:call(Server, rabbit_quorum_queue, infos,
                                    [rabbit_misc:r(<<"/">>, queue, QQ)]),
                    proplists:get_value(members, Info)
                end, ?DEFAULT_AWAIT).

stop_queue(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    %% The stream coordinator is also a ra process, we need to ensure the quorum tests
    %% are not affected by any other ra cluster that could be added in the future
    Children = length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    LQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                 declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% Check that the application and one ra node are up
    ?awaitMatch({ra, _, _},
                lists:keyfind(ra, 1,
                              rpc:call(Server, application, which_applications, [])),
                ?DEFAULT_AWAIT),
    Expected = Children + 1,
    ?awaitMatch(Expected,
                length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),
                ?DEFAULT_AWAIT),

    %% Delete the quorum queue
    ?assertMatch(#'queue.delete_ok'{}, amqp_channel:call(Ch, #'queue.delete'{queue = LQ})),
    %% Check that the application and process are down
    ?awaitMatch(Children,
                length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),
                30000),
    ?awaitMatch({ra, _, _},
                lists:keyfind(ra, 1,
                              rpc:call(Server, application, which_applications, [])),
                ?DEFAULT_AWAIT).

restart_queue(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    %% The stream coordinator is also a ra process, we need to ensure the quorum tests
    %% are not affected by any other ra cluster that could be added in the future
    Children = length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    LQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                 declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server),

    %% Check that the application and one ra node are up
    %% The node has just been restarted, let's give it a bit of time to be ready if needed
    ?awaitMatch({ra, _, _},
                lists:keyfind(ra, 1,
                              rpc:call(Server, application, which_applications, [])),
                ?DEFAULT_AWAIT),
    Expected = Children + 1,
    ?assertMatch(Expected,
                 length(rpc:call(Server, supervisor, which_children, [?SUPNAME]))),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server),
    delete_queues(Ch2, [LQ]).

idempotent_recover(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    LQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                 declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% kill default vhost to trigger recovery
    [{_, SupWrapperPid, _, _} | _] = rpc:call(Server, supervisor,
                                              which_children,
                                              [rabbit_vhost_sup_sup]),
    [{_, Pid, _, _} | _] = rpc:call(Server, supervisor,
                                    which_children,
                                    [SupWrapperPid]),
    %% kill the vhost process to trigger recover
    rpc:call(Server, erlang, exit, [Pid, kill]),


    %% validate quorum queue is still functional
    ?awaitMatch({ok, _, _},
                begin
                    RaName = ra_name(LQ),
                    ra:members({RaName, Server})
                end, ?DEFAULT_AWAIT),
    %% validate vhosts are running - or rather validate that at least one
    %% vhost per cluster is running
    ?awaitMatch(true,
                begin
                    Is = rpc:call(Server, rabbit_vhost,info_all, []),
                    lists:all(fun (I) ->
                                      #{cluster_state := ServerStatuses} = maps:from_list(I),
                                      maps:get(Server, maps:from_list(ServerStatuses)) =:= running
                              end, Is)
                end, ?DEFAULT_AWAIT),
    ok.

server_system_recover(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    LQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', LQ, 0, 0},
                 declare(Ch, LQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(LQ),
    _ = ra:members({RaName, Server}),
    EtsPid = ct_rpc:call(Server, erlang, whereis, [ra_log_ets]),
    ?assert(is_pid(EtsPid)),

    true = ct_rpc:call(Server, erlang, exit, [EtsPid, kill]),

    %% validate quorum queue is still functional
    ?awaitMatch({ok, _, _},
                begin
                    %% there is a small chance that a quorum queue process will crash
                    %% due to missing ETS table, in this case we need to keep
                    %% retrying awaiting the restart
                    catch ra:members({RaName, Server})
                end, ?DEFAULT_AWAIT),
    ok.

vhost_with_quorum_queue_is_deleted(Config) ->
    Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    VHost = <<"vhost2">>,
    QName = atom_to_binary(?FUNCTION_NAME, utf8),
    RaName = binary_to_atom(<<VHost/binary, "_", QName/binary>>, utf8),
    User = ?config(rmq_username, Config),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, Node, VHost, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Node,
                                                              VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    UId = rpc:call(Node, ra_directory, where_is, [quorum_queues, RaName]),
    ?assert(UId =/= undefined),
    ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost),
    %% validate quorum queues got deleted
    undefined = rpc:call(Node, ra_directory, where_is, [quorum_queues, RaName]),
    ok.

vhost_with_default_queue_type_declares_quorum_queue(Config) ->
    Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    VHost = atom_to_binary(?FUNCTION_NAME, utf8),
    QName = atom_to_binary(?FUNCTION_NAME, utf8),
    User = ?config(rmq_username, Config),

    AddVhostArgs = [VHost, #{default_queue_type => <<"quorum">>}, User],
    ok = rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_vhost, add,
                                      AddVhostArgs),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Node, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    ?assertEqual({'queue.declare_ok', QName, 0, 0}, declare(Ch, QName, [])),
    assert_queue_type(Node, VHost, QName, rabbit_quorum_queue),
    %% declaring again without a queue arg is ok
    ?assertEqual({'queue.declare_ok', QName, 0, 0}, declare(Ch, QName, [])),
    %% also using an explicit queue type should be ok
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    %% passive should work without x-queue-type
    ?assertEqual({'queue.declare_ok', QName, 0, 0}, declare_passive(Ch, QName, [])),
    %% passive with x-queue-type also should work
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare_passive(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% declaring an exclusive queue should declare a classic queue
    QNameEx = iolist_to_binary([QName, <<"_exclusive">>]),
    ?assertEqual({'queue.declare_ok', QNameEx, 0, 0},
                 amqp_channel:call(Ch, #'queue.declare'{queue = QNameEx,
                                                        exclusive = true,
                                                        durable = true,
                                                        arguments = []})),
    assert_queue_type(Node, VHost, QNameEx, rabbit_classic_queue),

    %% transient declares should also fall back to classic queues
    QNameTr = iolist_to_binary([QName, <<"_transient">>]),
    ?assertEqual({'queue.declare_ok', QNameTr, 0, 0},
                 amqp_channel:call(Ch, #'queue.declare'{queue = QNameTr,
                                                        exclusive = false,
                                                        durable = false,
                                                        arguments = []})),
    assert_queue_type(Node, VHost, QNameTr, rabbit_classic_queue),

    %% auto-delete declares should also fall back to classic queues
    QNameAd = iolist_to_binary([QName, <<"_delete">>]),
    ?assertEqual({'queue.declare_ok', QNameAd, 0, 0},
                 amqp_channel:call(Ch, #'queue.declare'{queue = QNameAd,
                                                        exclusive = false,
                                                        auto_delete = true,
                                                        durable = true,
                                                        arguments = []})),
    assert_queue_type(Node, VHost, QNameAd, rabbit_classic_queue),
    amqp_connection:close(Conn),
    ok.

node_wide_default_queue_type_declares_quorum_queue(Config) ->
    Node = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    rpc:call(Node, application, set_env, [rabbit, default_queue_type, rabbit_quorum_queue]),
    VHost = atom_to_binary(?FUNCTION_NAME, utf8),
    QName = atom_to_binary(?FUNCTION_NAME, utf8),
    User = ?config(rmq_username, Config),

    AddVhostArgs = [VHost, #{}, User],
    ok = rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_vhost, add,
        AddVhostArgs),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Node, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    ?assertEqual({'queue.declare_ok', QName, 0, 0}, declare(Ch, QName, [])),
    assert_queue_type(Node, VHost, QName, rabbit_quorum_queue),
    ?assertEqual({'queue.declare_ok', QName, 0, 0}, declare(Ch, QName, [])),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
        declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', QName, 0, 0}, declare_passive(Ch, QName, [])),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
        declare_passive(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    amqp_connection:close(Conn),

    rpc:call(Node, application, set_env, [rabbit, default_queue_type, rabbit_classic_queue]),
    ok.

restart_all_types(Config) ->
    %% Test the node restart with both types of queues (quorum and classic) to
    %% ensure there are no regressions
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    %% The stream coordinator is also a ra process, we need to ensure the quorum tests
    %% are not affected by any other ra cluster that could be added in the future
    Children = rpc:call(Server, supervisor, which_children, [?SUPNAME]),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ1 = <<"restart_all_types-qq1">>,
    ?assertEqual({'queue.declare_ok', QQ1, 0, 0},
                 declare(Ch, QQ1, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    QQ2 = <<"restart_all_types-qq2">>,
    ?assertEqual({'queue.declare_ok', QQ2, 0, 0},
                 declare(Ch, QQ2, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    CQ1 = <<"restart_all_types-classic1">>,
    ?assertEqual({'queue.declare_ok', CQ1, 0, 0}, declare(Ch, CQ1, [])),
    rabbit_ct_client_helpers:publish(Ch, CQ1, 1),
    CQ2 = <<"restart_all_types-classic2">>,
    ?assertEqual({'queue.declare_ok', CQ2, 0, 0}, declare(Ch, CQ2, [])),
    rabbit_ct_client_helpers:publish(Ch, CQ2, 1),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server),

    %% Check that the application and two ra nodes are up. Queues are restored
    %% after the broker is marked as "ready", that's why we need to wait for
    %% the condition.
    ?awaitMatch({ra, _, _},
                lists:keyfind(ra, 1,
                              rpc:call(Server, application, which_applications, [])),
                ?DEFAULT_AWAIT),
    Expected = length(Children) + 2,
    ?awaitMatch(Expected,
                length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),
                60000),
    %% Check the classic queues restarted correctly
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server),
    {#'basic.get_ok'{}, #amqp_msg{}} =
        amqp_channel:call(Ch2, #'basic.get'{queue  = CQ1, no_ack = false}),
    {#'basic.get_ok'{}, #amqp_msg{}} =
        amqp_channel:call(Ch2, #'basic.get'{queue  = CQ2, no_ack = false}),
    delete_queues(Ch2, [QQ1, QQ2, CQ1, CQ2]).

delete_queues(Ch, Queues) ->
    [amqp_channel:call(Ch, #'queue.delete'{queue = Q}) ||  Q <- Queues],
    ok.

stop_start_rabbit_app(Config) ->
    %% Test start/stop of rabbit app with both types of queues (quorum and
    %%  classic) to ensure there are no regressions
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    %% The stream coordinator is also a ra process, we need to ensure the quorum tests
    %% are not affected by any other ra cluster that could be added in the future
    Children = length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ1 = <<"stop_start_rabbit_app-qq">>,
    ?assertEqual({'queue.declare_ok', QQ1, 0, 0},
                 declare(Ch, QQ1, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    QQ2 = <<"quorum-q2">>,
    ?assertEqual({'queue.declare_ok', QQ2, 0, 0},
                 declare(Ch, QQ2, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    CQ1 = <<"stop_start_rabbit_app-classic">>,
    ?assertEqual({'queue.declare_ok', CQ1, 0, 0}, declare(Ch, CQ1, [])),
    rabbit_ct_client_helpers:publish(Ch, CQ1, 1),
    CQ2 = <<"stop_start_rabbit_app-classic2">>,
    ?assertEqual({'queue.declare_ok', CQ2, 0, 0}, declare(Ch, CQ2, [])),
    rabbit_ct_client_helpers:publish(Ch, CQ2, 1),

    ?assertEqual(ok, rabbit_control_helper:command(stop_app, Server)),
    %% Check the ra application has stopped (thus its supervisor and queues)
    rabbit_ct_helpers:await_condition(
        fun() ->
            Apps = rpc:call(Server, application, which_applications, []),
            %% we expect the app to NOT be running
            case lists:keyfind(ra, 1, Apps) of
                false      -> true;
                {ra, _, _} -> false
            end
        end, 30000),

    ?assertEqual(ok, rabbit_control_helper:command(start_app, Server)),

    %% Check that the application and two ra nodes are up
    rabbit_ct_helpers:await_condition(
        fun() ->
            Apps = rpc:call(Server, application, which_applications, []),
            case lists:keyfind(ra, 1, Apps) of
                false      -> false;
                {ra, _, _} -> true
            end
        end, 30000),
    Expected = Children + 2,
    ?assertMatch(Expected,
                 length(rpc:call(Server, supervisor, which_children, [?SUPNAME]))),
    %% Check the classic queues restarted correctly
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server),
    {#'basic.get_ok'{}, #amqp_msg{}} =
        amqp_channel:call(Ch2, #'basic.get'{queue  = CQ1, no_ack = false}),
    {#'basic.get_ok'{}, #amqp_msg{}} =
        amqp_channel:call(Ch2, #'basic.get'{queue  = CQ2, no_ack = false}),
    delete_queues(Ch2, [QQ1, QQ2, CQ1, CQ2]).

publish_confirm(Ch, QName) ->
    publish_confirm(Ch, QName, 2500).

publish_confirm(Ch, QName, Timeout) ->
    publish(Ch, QName),
    amqp_channel:register_confirm_handler(Ch, self()),
    ct:pal("waiting for confirms from ~ts", [QName]),
    receive
        #'basic.ack'{} ->
            ct:pal("CONFIRMED! ~ts", [QName]),
            ok;
        #'basic.nack'{} ->
            ct:pal("NOT CONFIRMED! ~ts", [QName]),
            fail
    after Timeout ->
              flush(1),
              exit(confirm_timeout)
    end.

publish_and_restart(Config) ->
    %% Test the node restart with both types of queues (quorum and classic) to
    %% ensure there are no regressions
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server),

    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    publish(rabbit_ct_client_helpers:open_channel(Config, Server), QQ),
    wait_for_messages_ready(Servers, RaName, 2),
    wait_for_messages_pending_ack(Servers, RaName, 0).

consume_in_minority(Config) ->
    [Server0, Server1, Server2] = rabbit_ct_broker_helpers:get_node_configs(
                                    Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    RaName = binary_to_atom(<<"%2F_", QQ/binary>>),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_quorum_queue:stop_server({RaName, Server1}),
    ok = rabbit_quorum_queue:stop_server({RaName, Server2}),

    ?assertExit(
       {{shutdown,
         {connection_closing,
          {server_initiated_close, 541,
           <<"INTERNAL_ERROR - failed consuming from quorum queue "
             "'consume_in_minority' in vhost '/'", _Reason/binary>>}}}, _},
       amqp_channel:subscribe(Ch, #'basic.consume'{queue = QQ}, self())),

    ok = rabbit_quorum_queue:restart_server({RaName, Server1}),
    ok = rabbit_quorum_queue:restart_server({RaName, Server2}).

get_in_minority(Config) ->
    [Server0, Server1, Server2] = rabbit_ct_broker_helpers:get_node_configs(
                                    Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    RaName = binary_to_atom(<<"%2F_", QQ/binary>>),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_quorum_queue:stop_server({RaName, Server1}),
    ok = rabbit_quorum_queue:stop_server({RaName, Server2}),

    ?assertExit({{shutdown, {connection_closing, {server_initiated_close, 541, _}}}, _},
                amqp_channel:call(Ch, #'basic.get'{queue = QQ,
                                                   no_ack = false})),

    ok = rabbit_quorum_queue:restart_server({RaName, Server1}),
    ok = rabbit_quorum_queue:restart_server({RaName, Server2}).

single_active_consumer_priority_take_over(Config) ->
    [Server0, Server1, _Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server0),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QName = ?config(queue_name, Config),
    Q1 = <<QName/binary, "_1">>,
    RaNameQ1 = binary_to_atom(<<"%2F", "_", Q1/binary>>, utf8),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>},
            {<<"x-single-active-consumer">>, bool, true}],
    ?assertEqual({'queue.declare_ok', Q1, 0, 0}, declare(Ch1, Q1, Args)),
    ok = subscribe(Ch1, Q1, false, <<"ch1-ctag1">>, [{"x-priority", byte, 1}]),

    ?assertMatch(#{single_active_consumer_id := {<<"ch1-ctag1">>, _}},
                 machine_overview({RaNameQ1, Server0})),

    #'confirm.select_ok'{} = amqp_channel:call(Ch2, #'confirm.select'{}),
    publish_confirm(Ch2, Q1),
    %% higher priority consumer attaches
    ok = subscribe(Ch2, Q1, false, <<"ch2-ctag1">>, [{"x-priority", byte, 3}]),

    %% Q1 should still have Ch1 as consumer as it has pending messages
     ?assertMatch(#{single_active_consumer_id := {<<"ch1-ctag1">>, _}},
                  machine_overview({RaNameQ1, Server0})),

    %% ack the message
    receive
        {#'basic.deliver'{consumer_tag = <<"ch1-ctag1">>,
                          delivery_tag = DeliveryTag}, _} ->
            amqp_channel:cast(Ch1, #'basic.ack'{delivery_tag = DeliveryTag,
                                                multiple     = false})
    after ?TIMEOUT ->
              flush(1),
              exit(basic_deliver_timeout)
    end,

    ?awaitMatch(#{single_active_consumer_id := {<<"ch2-ctag1">>, _}},
                machine_overview({RaNameQ1, Server0}),
                ?DEFAULT_AWAIT),
    ok.

single_active_consumer_priority_take_over_return(Config) ->
    single_active_consumer_priority_take_over_base(20, Config).

single_active_consumer_priority_take_over_requeue(Config) ->
    single_active_consumer_priority_take_over_base(-1, Config).

single_active_consumer_priority_take_over_base(DelLimit, Config) ->
    [Server0, Server1, _Server2] = Nodes =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    MinMacVers = lists:min([V || {ok, V} <-
                                 erpc:multicall(Nodes, rabbit_fifo, version, [])]),
    if MinMacVers < 7 ->
           throw({skip, "single_active_consumer_priority_take_over_base needs a higher machine verison"});
       true ->
           ok
    end,

    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server0),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QName = ?config(queue_name, Config),
    Q1 = <<QName/binary, "_1">>,
    RaNameQ1 = binary_to_atom(<<"%2F", "_", Q1/binary>>, utf8),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>},
            {<<"x-delivery-limit">>, long, DelLimit},
            {<<"x-single-active-consumer">>, bool, true}],
    ?assertEqual({'queue.declare_ok', Q1, 0, 0}, declare(Ch1, Q1, Args)),
    ok = subscribe(Ch1, Q1, false, <<"ch1-ctag1">>, [{"x-priority", byte, 1}]),

    ?assertMatch(#{single_active_consumer_id := {<<"ch1-ctag1">>, _}},
                 machine_overview({RaNameQ1, Server0})),
    #'confirm.select_ok'{} = amqp_channel:call(Ch2, #'confirm.select'{}),
    publish_confirm(Ch2, Q1),
    %% higher priority consumer attaches
    ok = subscribe(Ch2, Q1, false, <<"ch2-ctag1">>, [{"x-priority", byte, 3}]),

    %% Q1 should still have Ch1 as consumer as it has pending messages
    ?assertMatch(#{single_active_consumer_id := {<<"ch1-ctag1">>, _}},
                 machine_overview({RaNameQ1, Server0})),

    %% ack the message
    receive
        {#'basic.deliver'{consumer_tag = <<"ch1-ctag1">>,
                          delivery_tag = DeliveryTag}, _} ->
            amqp_channel:cast(Ch1, #'basic.nack'{delivery_tag = DeliveryTag})
    after ?TIMEOUT ->
              flush(1),
              exit(basic_deliver_timeout)
    end,

    ?awaitMatch(#{single_active_consumer_id := {<<"ch2-ctag1">>, _}},
                 machine_overview({RaNameQ1, Server0}), ?DEFAULT_AWAIT),
    receive
        {#'basic.deliver'{consumer_tag = <<"ch2-ctag1">>,
                          delivery_tag = DeliveryTag2}, _} ->
            amqp_channel:cast(Ch1, #'basic.ack'{delivery_tag = DeliveryTag2})
    after ?TIMEOUT ->
              flush(1),
              exit(basic_deliver_timeout_2)
    end,
    ok.

single_active_consumer_priority(Config) ->
    [Server0, Server1, Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server0),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server1),
    Ch3 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    QName = ?config(queue_name, Config),
    Q1 = <<QName/binary, "_1">>,
    Q2 = <<QName/binary, "_2">>,
    Q3 = <<QName/binary, "_3">>,
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>},
            {<<"x-single-active-consumer">>, bool, true}],
    ?assertEqual({'queue.declare_ok', Q1, 0, 0}, declare(Ch1, Q1, Args)),
    ?assertEqual({'queue.declare_ok', Q2, 0, 0}, declare(Ch2, Q2, Args)),
    ?assertEqual({'queue.declare_ok', Q3, 0, 0}, declare(Ch3, Q3, Args)),

    ok = subscribe(Ch1, Q1, false, <<"ch1-ctag1">>, [{"x-priority", byte, 3}]),
    ok = subscribe(Ch1, Q2, false, <<"ch1-ctag2">>, [{"x-priority", byte, 2}]),
    ok = subscribe(Ch1, Q3, false, <<"ch1-ctag3">>, [{"x-priority", byte, 1}]),


    ok = subscribe(Ch2, Q1, false, <<"ch2-ctag1">>, [{"x-priority", byte, 1}]),
    ok = subscribe(Ch2, Q2, false, <<"ch2-ctag2">>, [{"x-priority", byte, 3}]),
    ok = subscribe(Ch2, Q3, false, <<"ch2-ctag3">>, [{"x-priority", byte, 2}]),

    ok = subscribe(Ch3, Q1, false, <<"ch3-ctag1">>, [{"x-priority", byte, 2}]),
    ok = subscribe(Ch3, Q2, false, <<"ch3-ctag2">>, [{"x-priority", byte, 1}]),
    ok = subscribe(Ch3, Q3, false, <<"ch3-ctag3">>, [{"x-priority", byte, 3}]),


    RaNameQ1 = binary_to_atom(<<"%2F", "_", Q1/binary>>, utf8),
    RaNameQ2 = binary_to_atom(<<"%2F", "_", Q2/binary>>, utf8),
    RaNameQ3 = binary_to_atom(<<"%2F", "_", Q3/binary>>, utf8),
    %% assert each queue has a different consumer

    %% Q1 should have the consumer on Ch1
    %% Single active consumer election flows through Ra and is applied
    %% asynchronously, so poll rather than asserting once.
    ?awaitMatch(#{single_active_consumer_id := {<<"ch1-ctag1">>, _}},
                machine_overview({RaNameQ1, Server0}), ?DEFAULT_AWAIT),

    %% Q2 Ch2
    ?awaitMatch(#{single_active_consumer_id := {<<"ch2-ctag2">>, _}},
                machine_overview({RaNameQ2, Server0}), ?DEFAULT_AWAIT),

    %% Q3 Ch3
    ?awaitMatch(#{single_active_consumer_id := {<<"ch3-ctag3">>, _}},
                machine_overview({RaNameQ3, Server0}), ?DEFAULT_AWAIT),

    %% close Ch3
    _ = rabbit_ct_client_helpers:close_channel(Ch3),

    %% assert Q3 has Ch2 (priority 2) as consumer
    ?awaitMatch(#{single_active_consumer_id := {<<"ch2-ctag3">>, _}},
                machine_overview({RaNameQ3, Server0}), ?DEFAULT_AWAIT),

    %% close Ch2
    _ = rabbit_ct_client_helpers:close_channel(Ch2),

    %% assert all queues as has Ch1 as consumer
    ?awaitMatch(#{single_active_consumer_id := {<<"ch1-ctag1">>, _}},
                machine_overview({RaNameQ1, Server0}), ?DEFAULT_AWAIT),
    ?awaitMatch(#{single_active_consumer_id := {<<"ch1-ctag2">>, _}},
                machine_overview({RaNameQ2, Server0}), ?DEFAULT_AWAIT),
    ?awaitMatch(#{single_active_consumer_id := {<<"ch1-ctag3">>, _}},
                machine_overview({RaNameQ3, Server0}), ?DEFAULT_AWAIT),
    ok.

force_shrink_members_to_local_member(Config) ->
    %% `rabbit_queue_type_ra` was introduced in 4.3.0.
    case rabbit_ct_broker_helpers:is_feature_flag_supported(
           Config, 'rabbitmq_4.3.0') of
        true ->
            force_shrink_members_to_local_member_(Config);
        false ->
            {skip, "rabbit_queue_type_ra is not available on older nodes"}
    end.

force_shrink_members_to_local_member_(Config) ->
    [Server0, Server1, Server2] =
    rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    rabbit_ct_client_helpers:publish(Ch, QQ, 3),
    wait_for_messages_ready([Server0], RaName, 3),
    queue_utils:assert_number_of_replicas(
      Config, Server0, <<"/">>, QQ, 3),

    ?assertEqual(
       ok,
       rabbit_ct_broker_helpers:rpc(Config, Server0,
                                    rabbit_queue_type_ra,
                                    force_shrink_members_to_local_member,
                                    [<<"/">>, QQ])),

    wait_for_messages_ready([Server0], RaName, 3),
    queue_utils:assert_number_of_replicas(
      Config, Server0, <<"/">>, QQ, 1),

    ?assertEqual(
       {error, no_local_member},
       rabbit_ct_broker_helpers:rpc(Config, Server1,
                                    rabbit_queue_type_ra,
                                    force_shrink_members_to_local_member,
                                    [<<"/">>, QQ])),

    ?assertEqual(
       {error, no_local_member},
       rabbit_ct_broker_helpers:rpc(Config, Server2,
                                    rabbit_queue_type_ra,
                                    force_shrink_members_to_local_member,
                                    [<<"/">>, QQ])),

    %% Important: make sure to grow back one node at a time, waiting for the new member
    %% to become a voter before adding more.
    rpc:call(Server0, rabbit_quorum_queue, grow, [Server1, <<"/">>, <<".*">>, all]),
    ?awaitMatch(true,
                rpc:call(Server0, rabbit_queue_type_ra, all_members_stable,
                         [RaName, [Server0, Server1]]),
                ?DEFAULT_AWAIT),
    rpc:call(Server0, rabbit_quorum_queue, grow, [Server2, <<"/">>, <<".*">>, all]),

    queue_utils:assert_number_of_replicas(
      Config, Server0, <<"/">>, QQ, 3).

force_all_queues_shrink_member_to_current_member(Config) ->
    [Server0, Server1, Server2] =
    rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    AQ = ?config(alt_queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', AQ, 0, 0},
                 declare(Ch, AQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    QQs = [QQ, AQ],

    [begin
         RaName = ra_name(Q),
         rabbit_ct_client_helpers:publish(Ch, Q, 3),
         wait_for_messages_ready([Server0], RaName, 3),
         queue_utils:assert_number_of_replicas(
           Config, Server0, <<"/">>, Q, 3)
     end || Q <- QQs],

    %% match QQ only in shrink
    QQSpec = <<QQ/binary, "$">>,
    ok = rabbit_ct_broker_helpers:rpc(Config, Server0, rabbit_quorum_queue,
                                 force_all_queues_shrink_member_to_current_member, [QQSpec]),

    [{_, {error, noproc}}] =
        rabbit_ct_broker_helpers:rpc(Config, Server1, rabbit_quorum_queue,
            force_all_queues_shrink_member_to_current_member, [QQSpec]),

    [{_, {error, noproc}}] =
        rabbit_ct_broker_helpers:rpc(Config, Server2, rabbit_quorum_queue,
            force_all_queues_shrink_member_to_current_member, [QQSpec]),

    wait_for_messages_ready([Server0], ra_name(QQ), 3),
    queue_utils:assert_number_of_replicas(
        Config, Server0, <<"/">>, QQ, 1),

    wait_for_messages_ready([Server0], ra_name(AQ), 3),
    queue_utils:assert_number_of_replicas(
        Config, Server0, <<"/">>, AQ, 3),

    %% match all queues on shrink

    ok = rabbit_ct_broker_helpers:rpc(Config, Server0, rabbit_quorum_queue,
                                 force_all_queues_shrink_member_to_current_member, []),

    [begin
         RaName = ra_name(Q),
         wait_for_messages_ready([Server0], RaName, 3),
         queue_utils:assert_number_of_replicas(
           Config, Server0, <<"/">>, Q, 1)
     end || Q <- QQs],

    %% Important: make sure to grow back one node at a time, waiting for the new member
    %% to become a voter before adding more.
    rpc:call(Server0, rabbit_quorum_queue, grow, [Server1, <<"/">>, <<".*">>, all]),
    [?awaitMatch(true,
                 rpc:call(Server0, rabbit_queue_type_ra, all_members_stable,
                          [ra_name(Q), [Server0, Server1]]),
                 ?DEFAULT_AWAIT) || Q <- QQs],
    rpc:call(Server0, rabbit_quorum_queue, grow, [Server2, <<"/">>, <<".*">>, all]),

    [begin
         RaName = ra_name(Q),
         wait_for_messages_ready([Server0], RaName, 3),
         queue_utils:assert_number_of_replicas(
           Config, Server0, <<"/">>, Q, 3)
     end || Q <- QQs].

force_vhost_queues_shrink_member_to_current_member(Config) ->
    [Server0, Server1, Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch0 = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    AQ = ?config(alt_queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch0, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', AQ, 0, 0},
                 declare(Ch0, AQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    QQs = [QQ, AQ],

    VHost1 = <<"/">>,
    VHost2 = <<"another-vhost">>,
    VHosts = [VHost1, VHost2],

    User = ?config(rmq_username, Config),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, Server0, VHost2, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost2),
    Conn1 = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Server0, VHost2),
    {ok, Ch1} = amqp_connection:open_channel(Conn1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch1, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', AQ, 0, 0},
                 declare(Ch1, AQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    [rabbit_ct_client_helpers:publish(Ch, Q, 3) || Q <- QQs, Ch <- [Ch0, Ch1]],

    [begin
        QQRes = rabbit_misc:r(VHost, queue, Q),
        {ok, RaName} = rpc:call(Server0, rabbit_queue_type_util, qname_to_internal_name, [QQRes]),
        wait_for_messages_ready([Server0], RaName, 3),
         queue_utils:assert_number_of_replicas(
           Config, Server0, VHost, Q, 3)
    end || Q <- QQs, VHost <- VHosts],

    % match QQ only in VHost2 on shrink
    QQSpec = <<QQ/binary, "$">>,
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_vhost_queues_shrink_member_to_current_member, [VHost2, QQSpec]),

    [begin
        QQRes = rabbit_misc:r(VHost2, queue, Q),
        {ok, RaName} = rpc:call(Server0, rabbit_queue_type_util, qname_to_internal_name, [QQRes]),
        wait_for_messages_ready([Server0], RaName, 3),
        case Q of
            QQ ->
                queue_utils:assert_number_of_replicas(
                  Config, Server0, VHost2, Q, 1);
            AQ ->
                queue_utils:assert_number_of_replicas(
                  Config, Server0, VHost2, Q, 3)
        end
    end || Q <- QQs],

    [begin
        QQRes = rabbit_misc:r(VHost1, queue, Q),
        {ok, RaName} = rpc:call(Server0, rabbit_queue_type_util, qname_to_internal_name, [QQRes]),
        wait_for_messages_ready([Server0], RaName, 3),
         queue_utils:assert_number_of_replicas(
           Config, Server0, VHost1, Q, 3)
    end || Q <- QQs],

    % match all queues in VHost2 on shrink
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_vhost_queues_shrink_member_to_current_member, [VHost2]),

    [begin
        QQRes = rabbit_misc:r(VHost, queue, Q),
        {ok, RaName} = rpc:call(Server0, rabbit_queue_type_util, qname_to_internal_name, [QQRes]),
        wait_for_messages_ready([Server0], RaName, 3),
        case VHost of
            VHost1 ->
                queue_utils:assert_number_of_replicas(
                  Config, Server0, VHost, Q, 3);
            VHost2 ->
                queue_utils:assert_number_of_replicas(
                  Config, Server0, VHost, Q, 1)
        end
    end || Q <- QQs, VHost <- VHosts],

    %% Important: make sure to grow back one node at a time, waiting for the new member
    %% to become a voter before adding more (in this case, for VHost2 specifically).
    rpc:call(Server0, rabbit_quorum_queue, grow, [Server1, VHost2, <<".*">>, all]),
    [begin
         QQRes = rabbit_misc:r(VHost2, queue, Q),
         {ok, RN} = rpc:call(Server0, rabbit_queue_type_util, qname_to_internal_name, [QQRes]),
         ?awaitMatch(true,
                     rpc:call(Server0, rabbit_queue_type_ra, all_members_stable,
                              [RN, [Server0, Server1]]),
                     ?DEFAULT_AWAIT)
     end || Q <- QQs],
    rpc:call(Server0, rabbit_quorum_queue, grow, [Server2, VHost2, <<".*">>, all]),

    [begin
        QQRes = rabbit_misc:r(VHost, queue, Q),
        {ok, RaName} = rpc:call(Server0, rabbit_queue_type_util, qname_to_internal_name, [QQRes]),
        wait_for_messages_ready([Server0], RaName, 3),
        queue_utils:assert_number_of_replicas(
          Config, Server0, VHost, Q, 3)
    end || Q <- QQs, VHost <- VHosts].

force_checkpoint_on_queue(Config) ->
    check_quorum_queues_v8_compat(Config),
    [Server0, Server1, Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),

    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    N = 10_000,
    rabbit_ct_client_helpers:publish(Ch, QQ, N),
    wait_for_messages_ready([Server0], RaName, N),

    %% The state before any checkpoints
    rabbit_ct_helpers:await_condition(
      fun() ->
          {ok, State, _} = rpc:call(Server0, ra, member_overview, [{RaName, Server0}]),
          #{log := #{snapshot_index := LCI}} = State,
          LCI =:= undefined
      end),
    rabbit_ct_helpers:await_condition(
      fun() ->
          {ok, State, _} = rpc:call(Server1, ra, member_overview, [{RaName, Server1}]),
          #{log := #{snapshot_index := LCI}} = State,
          LCI =:= undefined
      end),
    rabbit_ct_helpers:await_condition(
      fun() ->
          {ok, State, _} = rpc:call(Server2, ra, member_overview, [{RaName, Server2}]),
          #{log := #{snapshot_index := LCI}} = State,
          LCI =:= undefined
      end),

    {ok, State0, _} = rpc:call(Server0, ra, member_overview, [{RaName, Server0}]),
    ct:pal("Ra server state before forcing a checkpoint: ~tp~n", [State0]),

    %% wait for longer than ?CHECK_MIN_INTERVAL_MS ms
    timer:sleep(?CHECK_MIN_INTERVAL_MS + 1000),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_checkpoint_on_queue, [QName]),

    %% Wait for initial checkpoint and make sure it's not 0
    rabbit_ct_helpers:await_condition(
      fun() ->
          {ok, State, _} = rpc:call(Server0, ra, member_overview, [{RaName, Server0}]),
          % ct:pal("Ra server state post forced checkpoint: ~tp~n", [State]),
          #{log := #{snapshot_index := LCI}} = State,
          (LCI =/= undefined) andalso (LCI >= N)
      end),
    rabbit_ct_helpers:await_condition(
      fun() ->
          {ok, State, _} = rpc:call(Server1, ra, member_overview, [{RaName, Server1}]),
          % ct:pal("Ra server state post forced checkpoint: ~tp~n", [State]),
          #{log := #{snapshot_index := LCI}} = State,
          (LCI =/= undefined) andalso (LCI >= N)
      end),
    rabbit_ct_helpers:await_condition(
      fun() ->
          {ok, State, _} = rpc:call(Server2, ra, member_overview, [{RaName, Server2}]),
          % ct:pal("Ra server state post forced checkpoint: ~tp~n", [State]),
          #{log := #{snapshot_index := LCI}} = State,
          (LCI =/= undefined) andalso (LCI >= N)
      end).

force_checkpoint(Config) ->
    [Server0, _Server1, _Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    QQName = rabbit_misc:r(<<"/">>, queue, QQ),
    CQ = <<"force_checkpoint_cq">>,
    RaName = ra_name(QQ),

    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ?assertEqual({'queue.declare_ok', CQ, 0, 0},
                 declare(Ch, CQ, [{<<"x-queue-type">>, longstr, <<"classic">>}])),

    rabbit_ct_client_helpers:publish(Ch, QQ, 3),
    wait_for_messages_ready([Server0], RaName, 3),

    ForceCheckpointRes = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_checkpoint, [<<".*">>, <<".*">>]),
    ExpectedRes = [{QQName, {ok}}],

    % Result should only have quorum queue
    ?assertEqual(ExpectedRes, ForceCheckpointRes).

repair_metadata_nodes_list_to_map(Config) ->
    IsEnabled = rabbit_ct_broker_helpers:is_feature_flag_enabled(
                  Config, track_qq_members_uids),
    case IsEnabled of
        false ->
            {skip, "nodes metadata reparation requires track_qq_members_uids ff"};
        true ->
            %% After feature flag `track_qq_members_uids` is enabled, quorum
            %% queues will convert their type state in metadata store
            %% from nodes list to node=>uid mappings
            UpdateFun =
                fun(QueueRec) ->
                        #{nodes := NodesMap} = TypeState = amqqueue:get_type_state(QueueRec),
                        amqqueue:set_type_state(QueueRec, TypeState#{nodes => maps:keys(NodesMap)})
                end,
            repair_metadata_nodes(Config, UpdateFun)
    end.

repair_metadata_nodes_added_member(Config) ->
    IsEnabled = rabbit_ct_broker_helpers:is_feature_flag_enabled(
                  Config, track_qq_members_uids),
    case IsEnabled of
        false ->
            {skip, "nodes metadata reparation requires track_qq_members_uids ff"};
        true ->
            Server1 = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
            UpdateFun =
                fun(QueueRec) ->
                        #{nodes := NodesMap} = TypeState = amqqueue:get_type_state(QueueRec),
                        amqqueue:set_type_state(QueueRec, TypeState#{nodes => maps:remove(Server1, NodesMap)})
                end,
            repair_metadata_nodes(Config, UpdateFun)
    end.

repair_metadata_nodes_removed_member(Config) ->
    IsEnabled = rabbit_ct_broker_helpers:is_feature_flag_enabled(
                  Config, track_qq_members_uids),
    case IsEnabled of
        false ->
            {skip, "nodes metadata reparation requires track_qq_members_uids ff"};
        true ->
            UpdateFun =
                fun(QueueRec) ->
                        #{nodes := NodesMap} = TypeState = amqqueue:get_type_state(QueueRec),
                        amqqueue:set_type_state(QueueRec, TypeState#{nodes => NodesMap#{'rabbit@foo' => <<"dummy_uid">>}})
                end,
            repair_metadata_nodes(Config, UpdateFun)
    end.

repair_metadata_nodes_added_removed_member(Config) ->
    IsEnabled = rabbit_ct_broker_helpers:is_feature_flag_enabled(
                  Config, track_qq_members_uids),
    case IsEnabled of
        false ->
            {skip, "nodes metadata reparation requires track_qq_members_uids ff"};
        true ->
            Server1 = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
            UpdateFun =
                fun(QueueRec) ->
                        #{nodes := NodesMap} = TypeState = amqqueue:get_type_state(QueueRec),
                        NewNodeMap = maps:remove(Server1, NodesMap#{'rabbit@foo' => <<"dummy_uid">>}),
                        amqqueue:set_type_state(QueueRec, TypeState#{nodes => NewNodeMap})
                end,
            repair_metadata_nodes(Config, UpdateFun)
    end.

repair_metadata_nodes(Config, UpdateFun) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    QQName = rabbit_misc:r(<<"/">>, queue, QQ),

    declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]),


    QueueRecBefore = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, lookup, [QQName]),

    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, update, [QQName, UpdateFun]),

    ?assertEqual(repaired, rpc:call(Server, rabbit_quorum_queue, repair_amqqueue_nodes,
                                    [QQName])),

    QueueRecAfter = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, lookup, [QQName]),

    ?assertEqual(QueueRecBefore, QueueRecAfter),
    ok.

recovery_checkpoint(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% Verify that recovery checkpoints are written on shutdown and used for
    %% faster recovery when the Ra member is restarted. The recovery checkpoint
    %% feature allows Ra to recover from a checkpoint instead of replaying the
    %% entire log from the last snapshot.
    [Server0, Server1, _Server2] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    %% Configure a low min_recovery_checkpoint_interval (100 entries) on all
    %% nodes to trigger recovery checkpoint writing with fewer messages.
    TestInterval = 100,
    EnvKey = quorum_min_recovery_checkpoint_interval,
    OldEnvs = [{S, rpc:call(S, application, get_env, [rabbit, EnvKey])}
               || S <- Servers],
    [ok = rpc:call(S, application, set_env, [rabbit, EnvKey, TestInterval])
     || S <- Servers],

    try
        Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
        #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
        QQ = ?config(queue_name, Config),
        RaName = ra_name(QQ),

        ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                     declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

        %% Get the data directory for the Ra server on Server1 to check for
        %% recovery checkpoint files.
        UId = proplists:get_value(
                RaName,
                rpc:call(Server1, ra_directory, list_registered, [quorum_queues])),
        DataDir = rpc:call(Server1, ra_env, server_data_dir, [quorum_queues, UId]),
        RecoveryCheckpointDir = filename:join(DataDir, <<"recovery_checkpoint">>),
        ct:pal("Recovery checkpoint directory: ~ts", [RecoveryCheckpointDir]),

        %% Publish enough messages to exceed min_recovery_checkpoint_interval.
        %% We need more than TestInterval (100) entries since the last snapshot.
        N = 200,
        [publish_confirm(Ch, QQ) || _ <- lists:seq(1, N)],
        wait_for_messages_ready([Server0], RaName, N),

        %% Verify no recovery checkpoint exists yet (server is still running).
        RCFilesBefore = case rpc:call(Server1, file, list_dir, [RecoveryCheckpointDir]) of
                            {ok, Files} -> Files;
                            {error, enoent} -> []
                        end,
        ct:pal("Recovery checkpoint files before stop: ~p", [RCFilesBefore]),

        %% Stop the Ra server on Server1 - this should trigger recovery checkpoint
        %% writing since we have more entries than min_recovery_checkpoint_interval.
        ct:pal("Stopping Ra server on ~p...", [Server1]),
        ok = rpc:call(Server1, ra, stop_server, [quorum_queues, {RaName, Server1}]),

        %% Check that a recovery checkpoint was written.
        {ok, RCFilesAfter} = rpc:call(Server1, file, list_dir, [RecoveryCheckpointDir]),
        ct:pal("Recovery checkpoint files after stop: ~p", [RCFilesAfter]),
        ?assert(length(RCFilesAfter) > 0,
                "Expected recovery checkpoint to be written on shutdown"),

        %% Verify the recovery checkpoint directory contains the expected files.
        [RCSubDir | _] = RCFilesAfter,
        RCPath = filename:join(RecoveryCheckpointDir, RCSubDir),
        {ok, RCContents} = rpc:call(Server1, file, list_dir, [RCPath]),
        ct:pal("Recovery checkpoint contents: ~p", [RCContents]),
        ?assert(lists:member("snapshot.dat", RCContents) orelse
                lists:member(<<"snapshot.dat">>, RCContents),
                "Expected snapshot.dat in recovery checkpoint"),

        %% Restart the Ra server and verify it recovers correctly.
        ct:pal("Restarting Ra server on ~p...", [Server1]),
        ok = rpc:call(Server1, ra, restart_server, [quorum_queues, {RaName, Server1}]),

        %% Wait for the server to rejoin the cluster.
        rabbit_ct_helpers:await_condition(
          fun() ->
                  case rpc:call(Server1, ra, members, [{RaName, Server1}]) of
                      {ok, Members, _Leader} ->
                          lists:keymember(Server1, 2, Members);
                      _ ->
                          false
                  end
          end, 30000),

        %% Verify state was recovered correctly by checking message count on both
        %% the leader and the restarted follower.
        ?awaitMatch({ok, {_, #{num_messages := N}}, _},
                    rpc:call(Server0, rabbit_fifo_client, local_query,
                             [{RaName, Server0}, overview]),
                    10000),
        ?awaitMatch({ok, {_, #{num_messages := N}}, _},
                    rpc:call(Server1, ra, local_query,
                             [{RaName, Server1}, fun rabbit_fifo:overview/1]),
                    10000),

        %% Consume a message to verify the queue is fully functional after recovery.
        Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server1),
        {#'basic.get_ok'{}, #amqp_msg{}} =
            amqp_channel:call(Ch1, #'basic.get'{queue = QQ, no_ack = true}),
        ct:pal("Successfully consumed message after recovery checkpoint restart"),
        ok
    after
        %% Restore original environment settings.
        [case OldVal of
             undefined ->
                 rpc:call(S, application, unset_env, [rabbit, EnvKey]);
             {ok, V} ->
                 rpc:call(S, application, set_env, [rabbit, EnvKey, V])
         end || {S, OldVal} <- OldEnvs]
    end.


% Tests that, if the process of a QQ is dead in the moment of declaring a policy
% that affects such queue, when the process is made available again, the policy
% will eventually get applied. (https://github.com/rabbitmq/rabbitmq-server/issues/7863)
policy_repair(Config) ->
    [Server0, _Server1, _Server2] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),

    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    ExpectedMaxLength1 = 10,
    Priority1 = 1,
    ok = rabbit_ct_broker_helpers:rpc(
        Config,
        0,
        rabbit_policy,
        set,
        [
            <<"/">>,
            <<QQ/binary, "_1">>,
            QQ,
            [{<<"max-length">>, ExpectedMaxLength1}, {<<"overflow">>, <<"reject-publish">>}],
            Priority1,
            <<"quorum_queues">>,
            <<"acting-user">>
        ]),

    % Wait for the policy to apply
    ?awaitMatch({ok, {_, #{config := #{max_length := ExpectedMaxLength1}}}, _},
                rpc:call(Server0, rabbit_fifo_client, local_query,
                         [{RaName, Server0}, overview]),
                ?DEFAULT_AWAIT),

    % Check the policy has been applied
    %   Insert MaxLength1 + some messages but after consuming all messages only
    %   MaxLength1 are retrieved.
    %   Checking twice to ensure consistency
    publish_confirm_many(Ch, QQ, ExpectedMaxLength1 + 1),
    % +1 because QQs let one pass
    wait_for_messages_ready(Servers, RaName, ExpectedMaxLength1 + 1),
    fail = publish_confirm(Ch, QQ),
    fail = publish_confirm(Ch, QQ),
    consume_all(Ch, QQ),

    % Set higher priority policy, allowing more messages
    ExpectedMaxLength2 = 20,
    Priority2 = 2,
    ok = rabbit_ct_broker_helpers:rpc(
        Config,
        0,
        rabbit_policy,
        set,
        [
            <<"/">>,
            <<QQ/binary, "_2">>,
            QQ,
            [{<<"max-length">>, ExpectedMaxLength2}, {<<"overflow">>, <<"reject-publish">>}],
            Priority2,
            <<"quorum_queues">>,
            <<"acting-user">>
        ]),

    % Wait for the policy to apply
    ?awaitMatch({ok, {_, #{config := #{max_length := ExpectedMaxLength2}}}, _},
                rpc:call(Server0, rabbit_fifo_client, local_query,
                         [{RaName, Server0}, overview]),
                ?DEFAULT_AWAIT),

    % Check the policy has been applied
    %   Insert MaxLength2 + some messages but after consuming all messages only
    %   MaxLength2 are retrieved.
    %   Checking twice to ensure consistency.
    % + 1 because QQs let one pass
    publish_confirm_many(Ch, QQ, ExpectedMaxLength2 + 1),
    wait_for_messages_ready(Servers, RaName, ExpectedMaxLength2 + 1),
    fail = publish_confirm(Ch, QQ),
    fail = publish_confirm(Ch, QQ),
    consume_all(Ch, QQ),

    % Ensure the queue process is unavailable
    [ok = ra:stop_server(quorum_queues, {RaName, Srv}) || Srv <- Servers],

    % Add policy with higher priority, allowing even more messages.
    ExpectedMaxLength3 = 30,
    Priority3 = 3,
    ok = rabbit_ct_broker_helpers:rpc(
        Config,
        0,
        rabbit_policy,
        set,
        [
            <<"/">>,
            <<QQ/binary, "_3">>,
            QQ,
            [{<<"max-length">>, ExpectedMaxLength3}, {<<"overflow">>, <<"reject-publish">>}],
            Priority3,
            <<"quorum_queues">>,
            <<"acting-user">>
        ]),

    % Restart the queue process.
    [ok = ra:restart_server(quorum_queues, {RaName, Srv}) || Srv <- Servers],

    % Wait for the queue to be available again.
    lists:foreach(fun(Srv) ->
        rabbit_ct_helpers:await_condition(
            fun () ->
                is_pid(
                    rabbit_ct_broker_helpers:rpc(
                        Config,
                        Srv,
                        erlang,
                        whereis,
                        [RaName]))
            end)
        end,
        Servers),

    % Wait for the policy to apply
    ?awaitMatch({ok, {_, #{config := #{max_length := ExpectedMaxLength3}}}, _},
                rpc:call(Server0, rabbit_fifo_client, local_query,
                         [{RaName, Server0}, overview]),
                ?DEFAULT_AWAIT),

    % Check the policy has been applied
    %   Insert MaxLength3 + some messages but after consuming all messages only
    %   MaxLength3 are retrieved.
    %   Checking twice to ensure consistency.
    % + 1 because QQs let one pass
    publish_confirm_many(Ch, QQ, ExpectedMaxLength3 + 1),
    wait_for_messages_ready(Servers, RaName, ExpectedMaxLength3 + 1),
    fail = publish_confirm(Ch, QQ),
    fail = publish_confirm(Ch, QQ),
    consume_all(Ch, QQ),
    [ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<QQ/binary, Suffix/binary>>)
     || Suffix <- [<<"_1">>, <<"_2">>, <<"_3">>]].

policy_repair_delivery_limit(Config) ->
    [Server0 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),

    %% The queue is unavailable, so it misses the policy change notification
    [ok = ra:stop_server(quorum_queues, {RaName, Srv}) || Srv <- Servers],
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, QQ, <<"^", QQ/binary, "$">>, <<"quorum_queues">>, [{<<"delivery-limit">>, 5}]),
    [ok = ra:restart_server(quorum_queues, {RaName, Srv}) || Srv <- Servers],

    ?awaitMatch({ok, {_, #{config := #{delivery_limit := 5}}}, _},
                rpc:call(Server0, rabbit_fifo_client, local_query,
                         [{RaName, Server0}, overview]),
                ?DEFAULT_AWAIT),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, QQ).

subscribe_from_each(Config) ->

    [Server0 | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    [begin
         publish_confirm(Ch, QQ)
     end || _ <- Servers],
    timer:sleep(100),
    %% roll the wal to force consumer messages to be read from disk
    [begin
         ok = rpc:call(S, ra_log_wal, force_roll_over, [ra_log_wal])
     end || S <- Servers],

    [begin
         ct:pal("NODE ~p", [S]),
         C = rabbit_ct_client_helpers:open_channel(Config, S),
         qos(C, 1, false),
         subscribe(C, QQ, false),
         receive
             {#'basic.deliver'{delivery_tag = DeliveryTag}, _} ->
                 amqp_channel:call(C, #'basic.ack'{delivery_tag = DeliveryTag})
         after 5000 ->
                   flush(1),
                   ct:fail("basic.deliver timeout")
         end,
         timer:sleep(256),
         rabbit_ct_client_helpers:close_channel(C),
         flush(1)

     end || S <- Servers],

    ok.

dont_leak_file_handles(Config) ->
    [Server0 | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    [begin
         publish_confirm(Ch, QQ)
     end || _ <- Servers],
    timer:sleep(100),
    %% roll the wal to force consumer messages to be read from disk
    [begin
         ok = rpc:call(S, ra_log_wal, force_roll_over, [ra_log_wal])
     end || S <- Servers],
    timer:sleep(256),

    ChsBefore = rpc:call(Server0, rabbit_channel, list, []),
    C = rabbit_ct_client_helpers:open_channel(Config, Server0),
    ChsAfter = rpc:call(Server0, rabbit_channel, list, []),
    [NCh1] = ChsAfter -- ChsBefore,
    qos(C, 1, false),
    subscribe(C, QQ, false),
    [begin
         receive
             {#'basic.deliver'{delivery_tag = DeliveryTag}, _} ->
                 amqp_channel:call(C, #'basic.ack'{delivery_tag = DeliveryTag})
         after 5000 ->
                   flush(1),
                   ct:fail("basic.deliver timeout")
         end
     end || _ <- Servers],
    flush(1),
    [{_, MonBy2}] = rpc:call(Server0, erlang, process_info, [NCh1, [monitored_by]]),
    RefsBefore = sets:from_list([M || M <- MonBy2, is_reference(M)]),
    %% delete queue
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    %% File handle monitors are cleaned up asynchronously after queue
    %% deletion. Poll until none of the monitors seen above are left.
    ?awaitMatch(
       true,
       begin
           [{_, MonBy3}] = rpc:call(Server0, erlang, process_info, [NCh1, [monitored_by]]),
           RefsAfter = sets:from_list([M || M <- MonBy3, is_reference(M)]),
           sets:is_empty(sets:intersection(RefsBefore, RefsAfter))
       end,
       30_000),

    rabbit_ct_client_helpers:close_channel(C),
    ok.

grow_queue(Config) ->
    [Server0, Server1, _Server2, _Server3, _Server4] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    AQ = ?config(alt_queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 5}])),
    ?assertEqual({'queue.declare_ok', AQ, 0, 0},
                 declare(Ch, AQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 5}])),

    QQs = [QQ, AQ],
    MsgCount = 3,

    [begin
        RaName = ra_name(Q),
        rabbit_ct_client_helpers:publish(Ch, Q, MsgCount),
        wait_for_messages_ready([Server0], RaName, MsgCount),
        {ok, Q0} = rpc:call(Server0, rabbit_amqqueue, lookup, [Q, <<"/">>]),
        Nodes0 = rabbit_queue_type:get_nodes(Q0),
        ?assertEqual(5, length(Nodes0))
    end || Q <- QQs],

    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_all_queues_shrink_member_to_current_member, []),

    TargetClusterSize_1 = 1,
    assert_grown_queues(QQs, Server0, TargetClusterSize_1, MsgCount),

    %% grow queues to node 'Server1'
    TargetClusterSize_2 = 2,
    Result1 = rpc:call(Server0, rabbit_quorum_queue, grow, [Server1, <<"/">>, <<".*">>, all]),
    %% [{{resource,<<"/">>,queue,<<"grow_queue">>},{ok,2}},
    %%  {{resource,<<"/">>,queue,<<"grow_queue_alt">>},{ok,2}},...]
    ?assert(lists:all(fun({_, {R, _}}) -> R =:= ok end, Result1)),
    assert_grown_queues(QQs, Server0, TargetClusterSize_2, MsgCount),

    %% grow queues to quorum cluster size '2' has no effect
    Result2 = rpc:call(Server0, rabbit_quorum_queue, grow, [TargetClusterSize_2, <<"/">>, <<".*">>, all]),
    ?assertEqual([], Result2),
    assert_grown_queues(QQs, Server0, TargetClusterSize_2, MsgCount),

    %% grow queues to quorum cluster size '3'
    TargetClusterSize_3 = 3,
    Result3 = rpc:call(Server0, rabbit_quorum_queue, grow, [TargetClusterSize_3, <<"/">>, <<".*">>, all, voter]),
    ?assert(lists:all(fun({_, {R, _}}) -> R =:= ok end, Result3)),
    assert_grown_queues(QQs, Server0, TargetClusterSize_3, MsgCount),

    %% grow queues to quorum cluster size '5'
    TargetClusterSize_5 = 5,
    Result4 = rpc:call(Server0, rabbit_quorum_queue, grow, [TargetClusterSize_5, <<"/">>, <<".*">>, all, voter]),
    ?assert(lists:all(fun({_, {R, _}}) -> R =:= ok end, Result4)),
    assert_grown_queues(QQs, Server0, TargetClusterSize_5, MsgCount),

    %% shrink all queues again down to 1 member
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_all_queues_shrink_member_to_current_member, []),
    assert_grown_queues(QQs, Server0, TargetClusterSize_1, MsgCount),

    %% grow queues to quorum cluster size > '5' (limit = 5).
    TargetClusterSize_10 = 10,
    rabbit_ct_helpers:await_condition(
        fun() ->
            rpc:call(Server0, rabbit_quorum_queue, grow,
                     [TargetClusterSize_10, <<"/">>, <<".*">>, all]),
            lists:all(
                fun(Q) ->
                    {ok, Q0} = rpc:call(Server0, rabbit_amqqueue, lookup, [Q, <<"/">>]),
                    length(rabbit_queue_type:get_nodes(Q0)) =:= TargetClusterSize_5
                end, QQs)
        end, 30_000),
    assert_grown_queues(QQs, Server0, TargetClusterSize_5, MsgCount),

    %% shrink all queues again down to 1 member
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_all_queues_shrink_member_to_current_member, []),
    assert_grown_queues(QQs, Server0, TargetClusterSize_1, MsgCount),

    %% attempt to grow queues to quorum cluster size < '0'.
    BadTargetClusterSize = -5,
    ?assertEqual({error, bad_quorum_cluster_size},
        rpc:call(Server0, rabbit_quorum_queue, grow, [BadTargetClusterSize, <<"/">>, <<".*">>, all])),

    %% shrink all queues again down to 1 member
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
        force_all_queues_shrink_member_to_current_member, []),
    assert_grown_queues(QQs, Server0, TargetClusterSize_1, MsgCount),

    %% grow queues to target quorum cluster size '5': fail, non_voters found
    rabbit_ct_helpers:await_condition(
      fun () ->
              Result7 = rpc:call(Server0, rabbit_quorum_queue, grow,
                                 [TargetClusterSize_5, <<"/">>, <<".*">>, all]),
              lists:all(
                fun({_, Err}) ->
                        Err =:= {error, TargetClusterSize_5, {error, non_voters_found}}
                end, Result7)
      end),
    assert_grown_queues(QQs, Server0, TargetClusterSize_5, MsgCount).

assert_grown_queues(Qs, Node, TargetClusterSize, MsgCount) ->
    [begin
        RaName = ra_name(Q),
        wait_for_messages_ready([Node], RaName, MsgCount),
        {ok, Q0} = rpc:call(Node, rabbit_amqqueue, lookup, [Q, <<"/">>]),
        Nodes0 = rabbit_queue_type:get_nodes(Q0),
        ?assertEqual(TargetClusterSize, length(Nodes0))
    end || Q <- Qs].

consumer_message_is_delevered_after_snapshot(Config) ->
    %% a consumer on a node that received a snapshot should have it's messages
    %% delivered
    [Server0, _Server1, Server2] = Nodes =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                      [rabbit, quorum_min_checkpoint_interval, 1]),

    Ch0 = rabbit_ct_client_helpers:open_channel(Config, Server0),
    #'confirm.select_ok'{} = amqp_channel:call(Ch0, #'confirm.select'{}),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch0, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% stop server on a follower node
    ok = rpc:call(Server2, ra, stop_server, [quorum_queues, {RaName, Server2}]),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    %% create a consumer
    qos(Ch2, 2, false),
    subscribe(Ch2, QQ, false),

    %% publish some messages and make sure a snapshot has been taken
    Msg = crypto:strong_rand_bytes(13_000),

    [publish(Ch0, QQ, Msg) || _ <- lists:seq(1, 5000)],
    amqp_channel:wait_for_confirms(Ch0, 5),
    %% need to sleep here a bit as QQs wont take
    %% snapshots more often than once every second
    timer:sleep(1100),

    %% then purge
    #'queue.purge_ok'{} = amqp_channel:call(Ch0, #'queue.purge'{queue = QQ}),

    MacVer = lists:min([V || {ok, V} <-
                             erpc:multicall(Nodes, rabbit_fifo, version, [])]),
    ct:pal("machine version is ~b", [MacVer]),

    %% only await snapshot if all members have at least machine version 8
    if MacVer >= 8 ->
           rabbit_ct_helpers:await_condition(
             fun () ->
                     {ok, #{log := Log}, _} = rpc:call(Server0, ra, member_overview,
                                                       [{RaName, Server0}]),
                     undefined =/= maps:get(snapshot_index, Log)
             end);
       true ->
           ok
    end,
    %% restart stopped member
    ok = rpc:call(Server2, ra, restart_server, [quorum_queues, {RaName, Server2}]),

    %% messages should be delivered
    receive
        {#'basic.deliver'{delivery_tag = _DeliveryTag}, _} ->
            ok
    after 30000 ->
              flush(1),
              ct:fail("expected messages were not delivered")
    end,
    ok.

gh_12635(Config) ->
    check_quorum_queues_v8_compat(Config),

    % https://github.com/rabbitmq/rabbitmq-server/issues/12635
    [Server0, _Server1, Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                      [rabbit, quorum_snapshot_interval, 1]),

    Ch0 = rabbit_ct_client_helpers:open_channel(Config, Server0),
    #'confirm.select_ok'{} = amqp_channel:call(Ch0, #'confirm.select'{}),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch0, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% stop member to simulate slow or down member
    ok = rpc:call(Server2, ra, stop_server, [quorum_queues, {RaName, Server2}]),

    publish_confirm(Ch0, QQ),
    publish_confirm(Ch0, QQ),

    %% a QQ will not take checkpoints more frequently than every 1s
    timer:sleep(1000),
    %% force a checkpoint on leader
    ok = rpc:call(Server0, ra, cast_aux_command, [{RaName, Server0}, force_checkpoint]),
    rabbit_ct_helpers:await_condition(
      fun () ->
              {ok, #{log := Log}, _} = rpc:call(Server0, ra, member_overview, [{RaName, Server0}]),
              undefined =/= maps:get(snapshot_index, Log)
      end),

    %% publish 1 more message
    publish_confirm(Ch0, QQ),

    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    %% subscribe then cancel, this will assign the messages against the consumer
    %% but as the member is down they will not be delivered
    qos(Ch2, 100, false),
    subscribe(Ch2, QQ, false),
    rabbit_ct_client_helpers:close_channel(Ch2),
    flush(100),
    %% purge
    #'queue.purge_ok'{} = amqp_channel:call(Ch0, #'queue.purge'{queue = QQ}),

    rabbit_ct_helpers:await_condition(
      fun () ->
              {ok, #{log := Log}, _} = rpc:call(Server0, ra, member_overview, [{RaName, Server0}]),
              undefined =/= maps:get(snapshot_index, Log)
      end),
    %% restart the down member
    ok = rpc:call(Server2, ra, restart_server, [quorum_queues, {RaName, Server2}]),
    Pid2 = rpc:call(Server2, erlang, whereis, [RaName]),
    ?assert(is_pid(Pid2)),
    Ref = erlang:monitor(process, Pid2),
    receive
        {'DOWN',Ref, process,_, _} ->
            ct:fail("unexpected DOWN")
    after 500 ->
              ok
    end,
    flush(1),
    ok.

priority_queue_fifo(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% testing: if hi priority messages are published before lo priority
    %% messages they are always consumed first (fifo)
    Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, hd(Servers)),
    Queue = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', Queue, 0, 0},
                 declare(Ch, Queue,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    ExpectedHi =
        [begin
             MsgP5 = integer_to_binary(P),
             ok = amqp_channel:cast(Ch, #'basic.publish'{routing_key = Queue},
                                    #amqp_msg{props = #'P_basic'{priority = P},
                                              payload = MsgP5}),
             MsgP5
             %% high priority is > 4
         end || P <- lists:seq(5, 10)],

    ExpectedLo =
        [begin
             MsgP1 = integer_to_binary(P),
             ok = amqp_channel:cast(Ch, #'basic.publish'{routing_key = Queue},
                                    #amqp_msg{props = #'P_basic'{priority = P},
                                              payload = MsgP1}),
             MsgP1
         end || P <- lists:seq(0, 4)],

    Expected = lists:reverse(ExpectedLo ++ ExpectedHi),
    RaName = ra_name(Queue),
    wait_for_messages_ready(Servers, RaName, length(Expected)),
    validate_queue(Ch, Queue, Expected),
    ok.

priority_queue_2_1_ratio(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% testing: if lo priority messages are published before hi priority
    %% messages are consumed in a 2:1 hi to lo ratio
    Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, hd(Servers)),
    Queue = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', Queue, 0, 0},
                 declare(Ch, Queue,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    ExpectedLo =
        [begin
             MsgP1 = integer_to_binary(P),
             ok = amqp_channel:cast(Ch, #'basic.publish'{routing_key = Queue},
                                    #amqp_msg{props = #'P_basic'{priority = P},
                                              payload = MsgP1}),
             MsgP1
         end || P <- lists:seq(0, 4)],
    ExpectedHi =
        [begin
             MsgP5 = integer_to_binary(P),
             ok = amqp_channel:cast(Ch, #'basic.publish'{routing_key = Queue},
                                    #amqp_msg{props = #'P_basic'{priority = P},
                                              payload = MsgP5}),
             MsgP5
             %% high priority is > 4
         end || P <- lists:seq(5, 14)],

    Expected = lists:reverse(ExpectedLo ++ ExpectedHi),
    RaName = ra_name(Queue),
    wait_for_messages_ready(Servers, RaName, length(Expected)),
    validate_queue(Ch, Queue, Expected),
    ok.

reject_after_leader_transfer(Config) ->
    [Server0, Server1, Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    RaName = binary_to_atom(<<"%2F_", QQ/binary>>, utf8),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    publish(Ch, QQ),

    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    {#'basic.get_ok'{delivery_tag = Tag}, #amqp_msg{}} =
        basic_get(Ch2, QQ, false, 10),

    ServerId1 = {RaName, Server1},
    ct:pal("transfer leadership ~p",
           [rabbit_ct_broker_helpers:rpc(Config, 0, ra,
                                         transfer_leadership, [ServerId1, ServerId1])]),
    ok = amqp_channel:call(Ch2, #'basic.reject'{delivery_tag = Tag,
                                                requeue = true}),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),

    {#'basic.get_ok'{delivery_tag = Tag2}, #amqp_msg{}} =
        basic_get(Ch2, QQ, false, 10),

    ok = amqp_channel:call(Ch2, #'basic.reject'{delivery_tag = Tag2,
                                                requeue = true}),
    ok.

delete_members(Config) ->
    [Server0, Server1, Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    AQ = ?config(alt_queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', AQ, 0, 0},
                 declare(Ch, AQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ?awaitMatch([{_, {ok, 2}}, {_, {ok, 2}}],
                rpc:call(Server0, rabbit_queue_type_ra, delete_members,
                         [<<".*">>, <<".*">>, Server2, all]),
                ?DEFAULT_AWAIT),
    ?awaitMatch([{_, {ok, 1}}, {_, {ok, 1}}],
                rpc:call(Server0, rabbit_queue_type_ra, delete_members,
                         [<<".*">>, <<".*">>, Server1, all]),
                ?DEFAULT_AWAIT),
    ?awaitMatch([{_, {error, 1, last_node}},
                 {_, {error, 1, last_node}}],
                rpc:call(Server0, rabbit_queue_type_ra, delete_members,
                         [<<".*">>, <<".*">>, Server0, all]),
                ?DEFAULT_AWAIT),
    ok.

rebalance(Config) ->
    [Server0, _, _] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),

    Q1 = <<"q1">>,
    Q2 = <<"q2">>,
    Q3 = <<"q3">>,
    Q4 = <<"q4">>,
    Q5 = <<"q5">>,

    ?assertEqual({'queue.declare_ok', Q1, 0, 0},
                 declare(Ch, Q1, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', Q2, 0, 0},
                 declare(Ch, Q2, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    {ok, _, {_, Leader1}} = ?awaitMatch({ok, _, {_, _}},
                                        ra:members({ra_name(Q1), Server0}),
                                        ?DEFAULT_AWAIT),
    {ok, _, {_, Leader2}} = ?awaitMatch({ok, _, {_, _}},
                                        ra:members({ra_name(Q2), Server0}),
                                        ?DEFAULT_AWAIT),
    rabbit_ct_client_helpers:publish(Ch, Q1, 3),
    rabbit_ct_client_helpers:publish(Ch, Q2, 2),

    ?assertEqual({'queue.declare_ok', Q3, 0, 0},
                 declare(Ch, Q3, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', Q4, 0, 0},
                 declare(Ch, Q4, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', Q5, 0, 0},
                 declare(Ch, Q5, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% Q1 and Q2 should not have moved leader, as these are the queues with more
    %% log entries and we allow up to two queues per node (3 nodes, 5 queues)
    ?awaitMatch({ok, _, {_, Leader1}}, ra:members({ra_name(Q1), Server0}), ?DEFAULT_AWAIT),
    ?awaitMatch({ok, _, {_, Leader2}}, ra:members({ra_name(Q2), Server0}), ?DEFAULT_AWAIT),

    %% Check that we have at most 2 queues per node
    ?awaitMatch(true,
                begin
                    {ok, Summary} = rpc:call(Server0, rabbit_amqqueue, rebalance, [quorum, ".*", ".*"]),
                    lists:all(fun(NodeData) ->
                                      lists:all(fun({_, V}) when is_integer(V) -> V =< 2;
                                                   (_) -> true end,
                                                NodeData)
                              end, Summary)
                end, ?DEFAULT_AWAIT),
    ok.

subscribe_should_fail_when_global_qos_true(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    qos(Ch, 10, true),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    try subscribe(Ch, QQ, false) of
        _ -> exit(subscribe_should_not_pass)
    catch
        _:_ = Err ->
        ct:pal("subscribe_should_fail_when_global_qos_true caught an error: ~tp", [Err])
    end,
    ok.

dead_letter_to_classic_queue(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    CQ = <<"classic-dead_letter_to_classic_queue">>,
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, CQ}
                                 ])),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0}, declare(Ch, CQ, [])),
    test_dead_lettering(true, Config, Ch, Servers, ra_name(QQ), QQ, CQ).

dead_letter_with_memory_limit(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    CQ = <<"classic-dead_letter_with_memory_limit">>,
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-max-in-memory-length">>, long, 0},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, CQ}
                                 ])),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0}, declare(Ch, CQ, [])),
    test_dead_lettering(true, Config, Ch, Servers, ra_name(QQ), QQ, CQ).

test_dead_lettering(PolicySet, Config, Ch, Servers, RaName, Source, Destination) ->
    publish(Ch, Source),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages(Config, [[Destination, <<"0">>, <<"0">>, <<"0">>]]),
    DeliveryTag = basic_get_tag(Ch, Source, false),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 1),
    wait_for_messages(Config, [[Destination, <<"0">>, <<"0">>, <<"0">>]]),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag,
                                        multiple     = false,
                                        requeue      = false}),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    case PolicySet of
        true ->
            wait_for_messages(Config, [[Destination, <<"1">>, <<"1">>, <<"0">>]]),
            _ = basic_get_tag(Ch, Destination, true);
        false ->
            wait_for_messages(Config, [[Destination, <<"0">>, <<"0">>, <<"0">>]])
    end.

dead_letter_policy(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    CQ = <<"classic-dead_letter_policy">>,
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0}, declare(Ch, CQ, [])),
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"dlx">>, <<"dead_letter.*">>, <<"queues">>,
           [{<<"dead-letter-exchange">>, <<"">>},
            {<<"dead-letter-routing-key">>, CQ}]),
    RaName = ra_name(QQ),
    test_dead_lettering(true, Config, Ch, Servers, RaName, QQ, CQ),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"dlx">>),
    test_dead_lettering(false, Config, Ch, Servers, RaName, QQ, CQ).

%% Test that messages are at most once dead lettered in the correct order
%% for reason 'maxlen'.
at_most_once_dead_letter_order_maxlen(Config) ->
    check_quorum_queues_v8_compat(Config),

    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    DLQ = <<"dead letter queue">>,

    ?assertEqual({'queue.declare_ok', DLQ, 0, 0},
                 declare(Ch, DLQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-overflow">>, longstr, <<"drop-head">>},
                                  {<<"x-max-length-bytes">>, long, 1000},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, DLQ}])),

    LargePayload = binary:copy(<<"x">>, 1500),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = <<"m1">>}),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = <<"m2">>}),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = LargePayload}),
    wait_for_consensus(QQ, Config),
    wait_for_consensus(DLQ, Config),
    RaName = ra_name(DLQ),
    wait_for_messages_ready(Servers, RaName, 3),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m1">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m2">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = LargePayload}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),

    [?assertEqual(#'queue.delete_ok'{message_count = 0},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- [QQ, DLQ]].

%% Test that messages are at most once dead lettered in the correct order
%% for reason 'rejected'.
at_most_once_dead_letter_order_rejected(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    DLQ = <<"dead letter queue">>,

    ?assertEqual({'queue.declare_ok', DLQ, 0, 0},
                 declare(Ch, DLQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, DLQ}])),

    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = <<"m1">>}),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = <<"m2">>}),

    ok = subscribe(Ch, QQ, false),
    receive {_, #amqp_msg{payload = P1}} ->
                ?assertEqual(<<"m1">>, P1)
    end,
    receive {_, #amqp_msg{payload = P2}} ->
                ?assertEqual(<<"m2">>, P2)
    end,
    ok = amqp_channel:call(Ch, #'basic.nack'{delivery_tag = 0,
                                             multiple = true,
                                             requeue = false}),

    wait_for_consensus(DLQ, Config),
    wait_for_messages_ready(Servers,  ra_name(DLQ), 2),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m1">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m2">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),

    [?assertEqual(#'queue.delete_ok'{message_count = 0},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- [QQ, DLQ]].

%% Test that messages are at most once dead lettered in the correct order
%% for reason 'delivery_limit' if an AMQP legacy channel gets closed.
at_most_once_dead_letter_order_delivery_limit_channel_closed(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    DLQ = <<"dead letter queue">>,

    ?assertEqual({'queue.declare_ok', DLQ, 0, 0},
                 declare(Ch, DLQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, 0},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, DLQ}])),

    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = <<"m1">>}),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = <<"m2">>}),

    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server),
    ok = subscribe(Ch2, QQ, false),
    receive {_, #amqp_msg{payload = P1}} ->
                ?assertEqual(<<"m1">>, P1)
    end,
    receive {_, #amqp_msg{payload = P2}} ->
                ?assertEqual(<<"m2">>, P2)
    end,
    %% Closing the channel without first settling acquired messages counts as
    %% failed delivery.
    amqp_channel:close(Ch2),

    wait_for_consensus(DLQ, Config),
    wait_for_messages_ready(Servers,  ra_name(DLQ), 2),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m1">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m2">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),

    [?assertEqual(#'queue.delete_ok'{message_count = 0},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- [QQ, DLQ]].

%% Test that messages are at most once dead lettered in the correct order
%% for reason 'delivery_limit' if an AMQP client settles with
%% delivery-failed=true in the modified outcome.
at_most_once_dead_letter_order_delivery_limit_modified_outcome(Config) ->
    {_, Session, LinkPair} = Init = init(Config),
    QName1 = <<"source quorum queue">>,
    QName2 = <<"target dead letter quorum queue">>,
    Addr1 = rabbitmq_amqp_address:queue(QName1),
    Addr2 = rabbitmq_amqp_address:queue(QName2),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QName1,
                #{arguments => #{<<"x-queue-type">> => {symbol, <<"quorum">>},
                                 <<"x-dead-letter-exchange">> => {utf8, <<>>},
                                 <<"x-dead-letter-routing-key">> => {utf8, QName2},
                                 <<"x-delivery-limit">> => {ulong, 0}}}),
    {ok, #{}} = rabbitmq_amqp_client:declare_queue(
                  LinkPair, QName2,
                  #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>}}}),

    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Addr1),
    wait_for_credit(Sender),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"t1">>, <<"m1">>)),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"t2">>, <<"m2">>)),
    ok = wait_for_accepts(2),
    ok = detach_link_sync(Sender),

    {ok, Receiver1} = amqp10_client:attach_receiver_link(
                        Session, <<"receiver 1">>, Addr1, unsettled),
    ok = amqp10_client:flow_link_credit(Receiver1, 2, never, false),
    M1 = receive {amqp10_msg, Receiver1, Msg1} -> Msg1
         after 9000 -> ct:fail({missing_msg, ?LINE})
         end,
    M2 = receive {amqp10_msg, Receiver1, Msg2} -> Msg2
         after 9000 -> ct:fail({missing_msg, ?LINE})
         end,
    ?assertEqual(<<"m1">>, amqp10_msg:body_bin(M1)),
    ?assertEqual(<<"m2">>, amqp10_msg:body_bin(M2)),
    %% Settle both messages with delivery-failed=true in the modified outcome.
    DeliveryFailed = true,
    ok = amqp10_client_session:disposition(Receiver1,
                                           amqp10_msg:delivery_id(M1),
                                           amqp10_msg:delivery_id(M2),
                                           true,
                                           {modified, DeliveryFailed, false, #{}}),
    ok = detach_link_sync(Receiver1),

    {ok, Receiver2} = amqp10_client:attach_receiver_link(
                        Session, <<"receiver 2">>, Addr2, settled),

    ok = amqp10_client:flow_link_credit(Receiver2, 2, never, false),
    receive {amqp10_msg, Receiver2, D1} ->
                ?assertEqual(<<"m1">>, amqp10_msg:body_bin(D1))
    after 9000 -> ct:fail({missing_msg, ?LINE})
    end,
    receive {amqp10_msg, Receiver2, D2} ->
                ?assertEqual(<<"m2">>, amqp10_msg:body_bin(D2))
    after 9000 -> ct:fail({missing_msg, ?LINE})
    end,
    ok = detach_link_sync(Receiver2),

    ?assertMatch({ok, #{message_count := 0}},
                 rabbitmq_amqp_client:delete_queue(LinkPair, QName1)),
    ?assertMatch({ok, #{message_count := 0}},
                 rabbitmq_amqp_client:delete_queue(LinkPair, QName2)),
    ok = close(Init).

%% Test that messages are at most once dead letter in the correct order
%% for reason 'expired'.
at_most_once_dead_letter_order_expired(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    DLQ = <<"dead letter queue">>,

    ?assertEqual({'queue.declare_ok', DLQ, 0, 0},
                 declare(Ch, DLQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, DLQ}])),

    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{payload = <<"m1">>}),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{props = #'P_basic'{expiration = <<"1">>},
                                     payload = <<"m2">>}),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{props = #'P_basic'{expiration = <<"1">>},
                                     payload = <<"m3">>}),
    wait_for_consensus(QQ, Config),
    wait_for_messages_ready(Servers, ra_name(QQ), 3),

    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m1">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = QQ,
                                                    no_ack = true})),

    wait_for_consensus(DLQ, Config),
    wait_for_messages_ready(Servers,  ra_name(DLQ), 2),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m2">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"m3">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = DLQ,
                                                    no_ack = true})),

    [?assertEqual(#'queue.delete_ok'{message_count = 0},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- [QQ, DLQ]].

invalid_policy(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"max-age">>, <<"invalid_policy.*">>, <<"queues">>,
           [{<<"max-age">>, <<"5s">>}]),
    Info = rpc:call(Server, rabbit_quorum_queue, infos,
                    [rabbit_misc:r(<<"/">>, queue, QQ)]),
    ?assertEqual('', proplists:get_value(policy, Info)),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"max-age">>).

pre_existing_invalid_policy(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"max-age">>, <<"invalid_policy.*">>, <<"queues">>,
           [{<<"max-age">>, <<"5s">>}]),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    Info = rpc:call(Server, rabbit_quorum_queue, infos,
                    [rabbit_misc:r(<<"/">>, queue, QQ)]),
    ?assertEqual('', proplists:get_value(policy, Info)),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"max-age">>),
    ok.

dead_letter_to_quorum_queue(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    QQ2 = <<"dead_letter_to_quorum_queue-q2">>,
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, QQ2}
                                 ])),
    ?assertEqual({'queue.declare_ok', QQ2, 0, 0},
                 declare(Ch, QQ2, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    RaName2 = ra_name(QQ2),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages_ready(Servers, RaName2, 0),
    wait_for_messages_pending_ack(Servers, RaName2, 0),
    DeliveryTag = basic_get_tag(Ch, QQ, false),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 1),
    wait_for_messages_ready(Servers, RaName2, 0),
    wait_for_messages_pending_ack(Servers, RaName2, 0),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag,
                                        multiple     = false,
                                        requeue      = false}),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages_ready(Servers, RaName2, 1),
    wait_for_messages_pending_ack(Servers, RaName2, 0),

    {#'basic.get_ok'{delivery_tag = _Tag},
     #amqp_msg{} = Msg} = basic_get(Ch, QQ2, false, 1),
    ct:pal("Msg ~p", [Msg]),
    flush(1000),
    ok.

dead_letter_from_classic_to_quorum_queue(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    CQ = <<"classic-q-dead_letter_from_classic_to_quorum_queue">>,
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0},
                 declare(Ch, CQ, [{<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, QQ}
                                 ])),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    publish(Ch, CQ),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages(Config, [[CQ, <<"1">>, <<"1">>, <<"0">>]]),
    DeliveryTag = basic_get_tag(Ch, CQ, false),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages(Config, [[CQ, <<"1">>, <<"0">>, <<"1">>]]),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag,
                                        multiple     = false,
                                        requeue      = false}),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages(Config, [[CQ, <<"0">>, <<"0">>, <<"0">>]]),
    _ = basic_get_tag(Ch, QQ, false),
    rabbit_ct_client_helpers:close_channel(Ch).

cleanup_queue_state_on_channel_after_publish(Config) ->
    %% Declare/delete the queue in one channel and publish on a different one,
    %% to verify that the cleanup is propagated through channels
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    %% The stream coordinator is also a ra process, we need to ensure the quorum tests
    %% are not affected by any other ra cluster that could be added in the future
    Children = length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),

    ChsBefore = rpc:call(Server, rabbit_channel, list, []),
    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch1, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    publish(Ch2, QQ),
    _Res = dirty_query(Servers, RaName, fun rabbit_fifo:query_consumer_count/1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages_ready(Servers, RaName, 1),
    [NCh1, NCh2] = rpc:call(Server, rabbit_channel, list, []) -- ChsBefore,
    %% Check the channel state contains the state for the quorum queue on
    %% channel 1 and 2
    %% Note: pg:get_local_members doesn't guarantee order, so we need to identify
    %% which channel has queue state
    {ChWithoutState, ChWithState} = case length(rpc:call(Server,
                                                         rabbit_channel,
                                                         list_queue_states,
                                                         [NCh1])) of
        0 -> {NCh1, NCh2};
        1 -> {NCh2, NCh1}
    end,
    wait_for_cleanup(Server, ChWithoutState, 0),
    wait_for_cleanup(Server, ChWithState, 1),
    %% then delete the queue and wait for the process to terminate
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch1, #'queue.delete'{queue = QQ})),
    rabbit_ct_helpers:await_condition(
      fun() ->
              Children == length(rpc:call(Server, supervisor, which_children,
                                          [?SUPNAME]))
      end, 30000),
    %% Check that all queue states have been cleaned
    wait_for_cleanup(Server, ChWithState, 0),
    wait_for_cleanup(Server, ChWithoutState, 0).

cleanup_queue_state_on_channel_after_subscribe(Config) ->
    %% Declare/delete the queue and publish in one channel, while consuming on a
    %% different one to verify that the cleanup is propagated through channels
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    %% The stream coordinator is also a ra process, we need to ensure the quorum tests
    %% are not affected by any other ra cluster that could be added in the future
    Children = length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),

    ChsBefore = rpc:call(Server, rabbit_channel, list, []),
    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch1, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    publish(Ch1, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    subscribe(Ch2, QQ, false),
    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag,
                          redelivered  = false}, _} ->
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 1),
            amqp_channel:cast(Ch2, #'basic.ack'{delivery_tag = DeliveryTag,
                                                multiple     = true}),
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 0)
    end,
    [NCh1, NCh2] = rpc:call(Server, rabbit_channel, list, []) -- ChsBefore,
    %% Check the channel state contains the state for the quorum queue on channel 1 and 2
    wait_for_cleanup(Server, NCh1, 1),
    wait_for_cleanup(Server, NCh2, 1),
    ?assertMatch(#'queue.delete_ok'{}, amqp_channel:call(Ch1, #'queue.delete'{queue = QQ})),
    rabbit_ct_helpers:await_condition(
      fun() ->
              Children == length(rpc:call(Server, supervisor, which_children, [?SUPNAME]))
      end, 30000),
    %% Check that all queue states have been cleaned
    wait_for_cleanup(Server, NCh1, 0),
    wait_for_cleanup(Server, NCh2, 0).

recover_from_single_failure(Config) ->
    [Server, Server1, Server2] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server2),
    Running = Servers -- [Server2],
    assert_cluster_status({Servers, Servers, Running}, Running),
    RaName = ra_name(QQ),

    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    wait_for_messages_ready([Server, Server1], RaName, 3),
    wait_for_messages_pending_ack([Server, Server1], RaName, 0),

    ok = rabbit_ct_broker_helpers:start_node(Config, Server2),
    wait_for_messages_ready(Servers, RaName, 3),
    wait_for_messages_pending_ack(Servers, RaName, 0).

declare_published_qq_on_3_nodes(Config) ->
    [Server, _, Server2] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    publish(Ch, QQ),
    amqp_channel:wait_for_confirms_or_die(Ch, 30),
    ?awaitMatch(3, count_online_nodes(Server, <<"/">>, QQ), ?DEFAULT_AWAIT),
    {Servers, Server, Server2, QQ, RaName}.

recover_missing_member_machine_version(Config) ->
    {Servers, Server, Server2, QQ, RaName} = declare_published_qq_on_3_nodes(Config),

    ?assertEqual(ok, rpc:call(Server2, ra, force_delete_server,
                              [quorum_queues, {RaName, Server2}])),
    ok = rabbit_ct_broker_helpers:stop_node(Config, Server2),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server2),

    ?awaitMatch(3, count_online_nodes(Server, <<"/">>, QQ), ?DEFAULT_AWAIT),
    ?awaitMatch(true, effective_machine_versions_match(Config, Servers, RaName),
                ?DEFAULT_AWAIT).

add_member_machine_version(Config) ->
    {Servers, Server, Server2, QQ, RaName} = declare_published_qq_on_3_nodes(Config),

    ?assertEqual(ok, rpc:call(Server, rabbit_queue_type_ra, delete_member,
                              [<<"/">>, QQ, Server2])),
    ?assertEqual(ok, rpc:call(Server, rabbit_queue_type_ra, add_member,
                              [<<"/">>, QQ, Server2, voter, 30_000])),

    ?awaitMatch(3, count_online_nodes(Server, <<"/">>, QQ), ?DEFAULT_AWAIT),
    ?awaitMatch(true, effective_machine_versions_match(Config, Servers, RaName),
                ?DEFAULT_AWAIT).

effective_machine_versions_match(Config, Servers, RaName) ->
    Versions = [rabbit_ct_broker_helpers:rpc(Config, S, ra, member_overview,
                                             [{RaName, S}], 5000)
                || S <- Servers],
    Effective = [V || {ok, #{effective_machine_version := V}, _} <- Versions],
    length(Effective) =:= length(Servers) andalso
        length(lists:usort(Effective)) =:= 1.

recover_from_multiple_failures(Config) ->
    [Server1, Server, Server2] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server1),
    Running = Servers -- [Server1],
    assert_cluster_status({Servers, Servers, Running}, Running),

    RaName = ra_name(QQ),

    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    %% The publishes above are not yet confirmed. They cannot be committed once the
    %% second node is stopped below.
    wait_for_messages_ready([Server], RaName, 3),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server2),
    assert_cluster_status({Servers, Servers, [Server]}, [Server]),

    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),

    %% Publishing without quorum: messages are written to the local Raft
    %% log but cannot be committed. The metrics update can take longer on
    %% slower hosts (runners).
    queue_utils:wait_for_messages([Server], RaName, 3,
                                  num_ready_messages, 60_000 div 256),
    queue_utils:wait_for_messages([Server], RaName, 0,
                                  num_checked_out, 60_000 div 256),

    ok = rabbit_ct_broker_helpers:start_node(Config, Server1),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server2),

    %% there is an assumption here that the messages were not lost and were
    %% recovered when a quorum was restored. Not the best test perhaps.
    queue_utils:wait_for_messages(Servers, RaName, 6,
                                  num_ready_messages, 60_000 div 256),
    queue_utils:wait_for_messages(Servers, RaName, 0,
                                  num_checked_out, 60_000 div 256).

publishing_to_unavailable_queue(Config) ->
    %% publishing to an unavailable queue but with a reachable member should result
    %% in the initial enqueuer command that is send syncronously to set up
    %% the enqueuer session timing out and the message being nacked
    [Server, Server1, Server2] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    TCh = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = binary_to_atom(<<"%2F_", QQ/binary>>, utf8),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(TCh, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    rabbit_quorum_queue:stop_server({RaName, Server1}),
    rabbit_quorum_queue:stop_server({RaName, Server2}),

    ct:pal("opening channel to ~w", [Server]),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    amqp_channel:register_confirm_handler(Ch, self()),
    publish_many(Ch, QQ, 1),
    %% this should result in a nack
    ok = receive
             #'basic.ack'{}  -> fail;
             #'basic.nack'{} -> ok
         after 90000 ->
                   flush(1),
                   exit(confirm_timeout)
         end,
    rabbit_quorum_queue:restart_server({RaName, Server1}),
    publish_many(Ch, QQ, 1),
    %% this should now be acked
    %% check we get at least on ack
    ok = receive
             #'basic.ack'{}  -> ok;
             #'basic.nack'{} -> fail
         after 90000 ->
                   flush(1),
                   exit(confirm_timeout)
         end,
    flush(1),
    rabbit_quorum_queue:restart_server({RaName, Server2}),
    ok.

leadership_takeover(Config) ->
    %% Kill nodes in succession forcing the takeover of leadership, and all messages that
    %% are in the queue.
    [Server, Server1, Server2] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_control_helper:command(stop_app, Server1),
    Running = Servers -- [Server1],
    assert_cluster_status({Servers, Servers, Running}, Running),

    RaName = ra_name(QQ),

    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),

    wait_for_messages_ready([Server], RaName, 3),
    wait_for_messages_pending_ack([Server], RaName, 0),

    ok = rabbit_control_helper:command(stop_app, Server2),
    ok = rabbit_control_helper:command(start_app, Server1),
    ok = rabbit_control_helper:command(stop_app, Server),
    ok = rabbit_control_helper:command(start_app, Server2),
    ok = rabbit_control_helper:command(stop_app, Server1),
    ok = rabbit_control_helper:command(start_app, Server),

    wait_for_messages_ready([Server2, Server], RaName, 3),
    wait_for_messages_pending_ack([Server2, Server], RaName, 0),

    ok = rabbit_control_helper:command(start_app, Server1),
    wait_for_messages_ready(Servers, RaName, 3),
    wait_for_messages_pending_ack(Servers, RaName, 0).

metrics_cleanup_on_leadership_takeover(Config) ->
    %% Queue core metrics should be deleted from a node once the leadership is transferred
    %% to another follower
    [Server, _, _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),

    wait_for_messages_ready([Server], RaName, 3),
    wait_for_messages_pending_ack([Server], RaName, 0),
    {ok, _, {_, Leader}} = ra:members({RaName, Server}),
    QRes = rabbit_misc:r(<<"/">>, queue, QQ),
    rabbit_ct_helpers:await_condition(
      fun() ->
              case rpc:call(Leader, ets, lookup, [queue_coarse_metrics, QRes]) of
                  [{QRes, 3, 0, 3, _}] -> true;
                  _ -> false
              end
      end, 30000),
    force_leader_change(Servers, QQ),
    rabbit_ct_helpers:await_condition(
      fun () ->
              [] =:= rpc:call(Leader, ets, lookup, [queue_coarse_metrics, QRes]) andalso
                  [] =:= rpc:call(Leader, ets, lookup, [queue_metrics, QRes])
      end, 30000),
    ok.

metrics_cleanup_on_leader_crash(Config) ->
    %% Queue core metrics should be deleted from a node once the leadership is transferred
    %% to another follower
    [Server | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),

    {ok, _, {Name, Leader}} = ra:members({RaName, Server}),
    QRes = rabbit_misc:r(<<"/">>, queue, QQ),
    rabbit_ct_helpers:await_condition(
      fun() ->
              case rpc:call(Leader, ets, lookup, [queue_coarse_metrics, QRes]) of
                  [{QRes, 3, 0, 3, _}] -> true;
                  _ -> false
              end
      end, 30000),
    Pid = rpc:call(Leader, erlang, whereis, [Name]),
    rpc:call(Leader, erlang, exit, [Pid, kill]),
    [Other | _] = lists:delete(Leader, Servers),
    catch ra:trigger_election(Other),
    %% kill it again just in case it came straight back up again
    catch rpc:call(Leader, erlang, exit, [Pid, kill]),

    %% this isn't a reliable test as the leader can be restarted so quickly
    %% after a crash it is elected leader of the next term as well.
    rabbit_ct_helpers:await_condition(
      fun() ->
              [] == rpc:call(Leader, ets, lookup, [queue_coarse_metrics, QRes])
      end, 30000),
    ok.


delete_declare(Config) ->
    %% Delete cluster in ra is asynchronous, we have to ensure that we handle that in rmq
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config,
                                                                   nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 3),

    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    %% the actual data deletions happen after the call has returned as a quorum
    %% queue leader waits for all nodes to confirm they replicated the poison
    %% pill before terminating itself.
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            %% when in mixed versions the QQ may not be able to apply the posion
            %% pill for all nodes so need to wait longer for forced delete to
            %% happen
            timer:sleep(10000);
        false ->
            timer:sleep(1000)
    end,

    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% Ensure that is a new queue and it's empty
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 0).

delete_while_publishing(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    PublisherChan = rabbit_ct_client_helpers:open_channel(Config, Server),
    DeleterChan = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(PublisherChan, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    #'queue.bind_ok'{} = amqp_channel:call(
                           PublisherChan, #'queue.bind'{queue = QQ,
                                                        exchange = <<"amq.fanout">>}),
    #'confirm.select_ok'{} = amqp_channel:call(PublisherChan, #'confirm.select'{}),
    %% Publish without waiting for individual confirms so that some are still
    %% in flight when the queue is deleted on a separate channel.
    [ok = amqp_channel:cast(PublisherChan,
                            #'basic.publish'{exchange = <<"amq.fanout">>,
                                             routing_key = QQ},
                            #amqp_msg{payload = erlang:integer_to_binary(N)})
     || N <- lists:seq(1, 50_000)],
    delete_queues(DeleterChan, [QQ]),
    ?assert(amqp_channel:wait_for_confirms_or_die(PublisherChan, ?TIMEOUT)).

delete_ra_cluster_already_shutting_down(Config) ->
    [Server | _] = Servers0 = rabbit_ct_broker_helpers:get_node_configs(Config,
                                                                        nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers0, RaName, 3),

    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Q} = rpc:call(Server, rabbit_amqqueue, lookup, [QName]),

    %% Mock ra:delete_cluster/2 to return {error, {shutdown, delete}} simulating
    %% a cluster that is already shutting down
    ok = rpc:call(Server, meck, new, [ra, [passthrough, no_link]]),
    ok = rpc:call(Server, meck, expect,
                  [ra, delete_cluster, 2,
                   {error, {shutdown, delete}}]),

    Result = rpc:call(Server, rabbit_quorum_queue, delete,
                      [Q, false, false, <<"test-user">>]),
    ?assertMatch({ok, _}, Result),

    ok = rpc:call(Server, meck, unload, [ra]),

    %% Verify the queue metadata was cleaned up
    ?assertEqual({error, not_found},
                 rpc:call(Server, rabbit_amqqueue, lookup, [QName])).

concurrent_vhost_delete_with_quorum_queue(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    VHost = <<"concurrent_delete_vhost">>,
    User = ?config(rmq_username, Config),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, Server, VHost, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),

    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Server, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    [declare(Ch, <<"qq_", (integer_to_binary(N))/binary>>,
             [{<<"x-queue-type">>, longstr, <<"quorum">>}])
     || N <- lists:seq(1, 5)],
    amqp_connection:close(Conn),

    Self = self(),
    Deleter = fun() ->
        Res = rpc:call(Server, rabbit_vhost, delete, [VHost, User]),
        Self ! {delete_result, self(), Res}
    end,
    Pid1 = spawn_link(Deleter),
    Pid2 = spawn_link(Deleter),

    Results = [receive {delete_result, P, R} -> R
               after ?TIMEOUT -> ct:fail(timeout)
               end || P <- [Pid1, Pid2]],

    ?assert(lists:member(ok, Results)),
    [case R of
         ok -> ok;
         {error, {no_such_vhost, _}} -> ok;
         Other -> ct:fail({unexpected_result, Other})
     end || R <- Results],

    ?assertEqual(false, rpc:call(Server, rabbit_vhost, exists, [VHost])).

sync_queue(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    {error, _, _} =
        rabbit_ct_broker_helpers:rabbitmqctl(Config, 0, [<<"sync_queue">>, QQ]),
    ok.

cancel_sync_queue(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    {error, _, _} =
        rabbit_ct_broker_helpers:rabbitmqctl(Config, 0, [<<"cancel_sync_queue">>, QQ]),
    ok.

%% Test case for https://github.com/rabbitmq/rabbitmq-server/issues/5141
%% Tests backwards compatibility in 3.9 / 3.8 mixed version cluster.
%% Server 1 runs a version AFTER queue type interface got introduced.
%% Server 2 runs a version BEFORE queue type interface got introduced.
channel_handles_ra_event(Config) ->
    Server1 = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Server2 = rabbit_ct_broker_helpers:get_node_config(Config, 1, nodename),
    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server1),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    Q1 = ?config(queue_name, Config),
    Q2 = ?config(alt_queue_name, Config),
    ?assertMatch({'queue.declare_ok', Q1, 0, 0},
                 declare(Ch2, Q1,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>},
                          {<<"x-quorum-initial-group-size">>, long, 1}])),
    ?assertMatch({'queue.declare_ok', Q2, 0, 0},
                 declare(Ch2, Q2,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>},
                          {<<"x-quorum-initial-group-size">>, long, 1}])),
    publish(Ch1, Q1),
    publish(Ch1, Q2),
    wait_for_messages(Config, [[Q1, <<"1">>, <<"1">>, <<"0">>]]),
    wait_for_messages(Config, [[Q2, <<"1">>, <<"1">>, <<"0">>]]),
    ?assertEqual(1, basic_get_tag(Ch1, Q1, false)),
    ?assertEqual(2, basic_get_tag(Ch1, Q2, false)).

declare_during_node_down(Config) ->
    [DownServer, Server, _] = Servers = rabbit_ct_broker_helpers:get_node_configs(
                                          Config, nodename),

    stop_node(Config, DownServer),
    Running = Servers -- [DownServer],
    assert_cluster_status({Servers, Servers, Running}, Running),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    %% Since there are not sufficient running nodes, we expect that
    %% also stopped nodes are selected as replicas.
    UniqueMembers = lists:usort(Servers),
    ?awaitMatch(UniqueMembers,
                begin
                    {ok, Members0, _} = ra:members({RaName, Server}),
                    Members = lists:map(fun({_, N}) -> N end, Members0),
                    lists:usort(Members)
                end, 30_000),
    rabbit_ct_broker_helpers:start_node(Config, DownServer),
    assert_clustered(Servers),

    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),

    SubCh = rabbit_ct_client_helpers:open_channel(Config, DownServer),
    subscribe(SubCh, QQ, false),
    receive_and_ack(Ch),
    wait_for_messages_ready(Servers, RaName, 0),
    ok.

projection_timeout_cleanup(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    SeedQueues = [?config(alt_queue_name, Config),
                  ?config(alt_2_queue_name, Config)],
    ClientLocalArgs = [{<<"x-queue-type">>, longstr, <<"quorum">>},
                       {<<"x-queue-leader-locator">>, longstr, <<"client-local">>}],
    BalancedArgs = [{<<"x-queue-type">>, longstr, <<"quorum">>},
                    {<<"x-queue-leader-locator">>, longstr, <<"balanced">>}],

    %% Seed leaders on the declaring node, so the balanced locator selects a
    %% remote leader for QQ in this three-node cluster.
    [?assertEqual({'queue.declare_ok', Queue, 0, 0},
                  declare(Ch, Queue, ClientLocalArgs))
     || Queue <- SeedQueues],

    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    ok = rabbit_ct_broker_helpers:rpc(Config, Server, meck, new,
                                      [rabbit_queue_type_util, [passthrough, no_link]]),
    try
        %% Exhausting the retries raises the real exit, so that a change to it
        %% cannot leave the clause that catches it unreachable.
        ok = rabbit_ct_broker_helpers:rpc(
               Config, Server, meck, expect,
               [rabbit_queue_type_util, wait_for_projection,
                fun(Leader, QName0) when QName0 =:= QName, Leader =/= Server ->
                        rabbit_queue_type_util:wait_for_remote_projection(
                          Leader, QName0, 0);
                   (Leader, QName0) ->
                        meck:passthrough([Leader, QName0])
                end]),

        Result = rabbit_ct_broker_helpers:rpc(
                   Config, Server, rabbit_amqqueue, declare,
                   [QName, true, false, BalancedArgs, none, <<"test-user">>]),
        ?assertMatch(
           {protocol_error, internal_error, _,
            [_, _, _, {timeout, wait_for_remote_projection, _, QName}]}, Result),
        %% The timeout happened before ra:start_cluster/3. The queue definition
        %% must be removed so a later declaration can create a real Ra cluster.
        ?awaitMatch({error, not_found},
                    rabbit_ct_broker_helpers:rpc(Config, Server,
                                                 rabbit_amqqueue, lookup, [QName]),
                    30_000)
    after
        ok = rabbit_ct_broker_helpers:rpc(Config, Server, meck, unload,
                                          [rabbit_queue_type_util])
    end,

    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, BalancedArgs)),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    publish(Ch, QQ),
    amqp_channel:wait_for_confirms_or_die(Ch, 30),
    wait_for_messages_ready(Servers, ra_name(QQ), 1),
    ?assertEqual(1, basic_get_tag(Ch, QQ, false)),

    [?assertMatch(#'queue.delete_ok'{},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Queue}))
     || Queue <- [QQ | SeedQueues]],
    ok.

simple_confirm_availability_on_leader_change(Config) ->
    [Node1, Node2, _Node3] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    %% declare a queue on node2 - this _should_ host the leader on node 2
    DCh = rabbit_ct_client_helpers:open_channel(Config, Node2),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(DCh, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    erlang:process_flag(trap_exit, true),
    %% open a channel to another node
    Ch = rabbit_ct_client_helpers:open_channel(Config, Node1),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    ok = publish_confirm(Ch, QQ),

    %% stop the node hosting the leader
    ok = rabbit_ct_broker_helpers:stop_node(Config, Node2),
    Running = Servers -- [Node2],
    assert_cluster_status({Servers, Servers, Running}, Running),

    %% this should not fail as the channel should detect the new leader and
    %% resend to that. Use a generous timeout because on slow CI.
    ok = publish_confirm(Ch, QQ, 15000),
    ok = rabbit_ct_broker_helpers:start_node(Config, Node2),
    ok.

confirm_availability_on_leader_change(Config) ->
    [Node1, Node2, _Node3] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    %% declare a queue on node2 - this _should_ host the leader on node 2
    DCh = rabbit_ct_client_helpers:open_channel(Config, Node2),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(DCh, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    erlang:process_flag(trap_exit, true),
    Publisher = spawn_link(
                  fun () ->
                          %% open a channel to another node
                          Ch = rabbit_ct_client_helpers:open_channel(Config, Node1),
                          #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
                          ConfirmLoop = fun Loop() ->
                                                ok = publish_confirm(Ch, QQ, 15000),
                                                receive
                                                    {done, P} ->
                                                        P ! publisher_done,
                                                        ok
                                                after 0 ->
                                                        Loop()
                                                end
                                        end,
                          ConfirmLoop()
                  end),

    %% Instead of waiting a random amount of time, let's wait
    %% until (at least) 100 new messages are published.
    wait_for_new_messages(Config, Node1, QQ, 100),
    %% stop the node hosting the leader
    stop_node(Config, Node2),
    Running = Servers -- [Node2],
    assert_cluster_status({Servers, Servers, Running}, Running),

    %% this should not fail as the channel should detect the new leader and
    %% resend to that
    wait_for_new_messages(Config, Node1, QQ, 100),
    Publisher ! {done, self()},
    receive
        publisher_done ->
            ok;
        {'EXIT', Publisher, Err} ->
            ok = rabbit_ct_broker_helpers:start_node(Config, Node2),
            exit(Err)
    after ?TIMEOUT ->
              ok = rabbit_ct_broker_helpers:start_node(Config, Node2),
              flush(100),
              exit(nothing_received_from_publisher_process)
    end,
    ok = rabbit_ct_broker_helpers:start_node(Config, Node2),
    ok.

wait_for_new_messages(Config, Node, Name, Increase) ->
    wait_for_new_messages(Config, Node, Name, Increase, 60000).

wait_for_new_messages(Config, Node, Name, Increase, Timeout) ->
    Infos = rabbit_ct_broker_helpers:rabbitmqctl_list(
              Config, Node, ["list_queues", "name", "messages"]),
    case [Props || Props <- Infos, hd(Props) == Name] of
        [[Name, Msgs0]] ->
            Msgs = binary_to_integer(Msgs0),
            queue_utils:wait_for_min_messages(Config, Name, Msgs + Increase);
        _ when Timeout >= 0 ->
            Sleep = 200,
            timer:sleep(Sleep),
            wait_for_new_messages(
              Config, Node, Name, Increase, Timeout - Sleep)
    end.

flush(T) ->
    receive X ->
                ct:pal("flushed ~p", [X]),
                flush(T)
    after T ->
              ok
    end.


add_member_not_running(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    ct:pal("add_member_not_running config ~tp", [Config]),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({error, noconnection},
                 rpc:call(Server, rabbit_queue_type_ra, add_member,
                          [<<"/">>, QQ, 'rabbit@burrow', voter, 5000])).

add_member_classic(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    CQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0}, declare(Ch, CQ, [])),
    ?assertEqual({error, {unsupported, rabbit_classic_queue}},
                 rpc:call(Server, rabbit_queue_type_ra, add_member,
                          [<<"/">>, CQ, Server, voter, 5000])).

add_member_wrong_type(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    SQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', SQ, 0, 0},
                 declare(Ch, SQ, [{<<"x-queue-type">>, longstr, <<"stream">>}])),
    ?assertEqual({error, {unsupported, rabbit_stream_queue}},
                 rpc:call(Server, rabbit_queue_type_ra, add_member,
                          [<<"/">>, SQ, Server, voter, 5000])).

add_member_already_a_member(Config) ->
    [Server, Server2 | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    R1 = rpc:call(Server, rabbit_amqqueue, lookup, [{resource, <<"/">>, queue, QQ}]),
    %% idempotent by design
    ?assertEqual(ok,
                 rpc:call(Server, rabbit_queue_type_ra, add_member,
                          [<<"/">>, QQ, Server, voter, 5000])),
    ?assertEqual(R1, rpc:call(Server, rabbit_amqqueue, lookup, [{resource, <<"/">>, queue, QQ}])),
    ?assertEqual(ok,
                 rpc:call(Server, rabbit_queue_type_ra, add_member,
                          [<<"/">>, QQ, Server2, voter, 5000])),
    ?assertEqual(R1, rpc:call(Server, rabbit_amqqueue, lookup, [{resource, <<"/">>, queue, QQ}])).

add_member_not_found(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    ?assertEqual({error, not_found},
                 rpc:call(Server, rabbit_queue_type_ra, add_member,
                          [<<"/">>, QQ, Server, voter, 5000])).

add_member(Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "an older node cannot join a cluster seeded by a newer one"};
        false ->
            add_member_(Config)
    end.

add_member_(Config) ->
    [Server0, Server1] = Servers0 =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?assertEqual({error, noconnection},
                 rpc:call(Server1, rabbit_queue_type_ra, add_member,
                          [<<"/">>, QQ, Server0, voter, 5000])),
    ok = rabbit_control_helper:command(join_cluster, Server0, [atom_to_list(Server1)], []),
    ?assertEqual(ok, rpc:call(Server0, rabbit_queue_type_ra, add_member,
                              [<<"/">>, QQ, Server0, voter, 5000])),
    ct:pal("Query quorum queue info"),
    Info = rpc:call(Server1, rabbit_quorum_queue, infos,
                    [rabbit_misc:r(<<"/">>, queue, QQ)]),
    Servers = lists:sort(Servers0),
    ?assertEqual(Servers, lists:sort(proplists:get_value(online, Info, []))).

add_member_2(Config) ->
    %% this tests a scenario where an older node version is running a QQ
    %% and a member is added on a newer node version (for mixed testing)

    [Server0, Server1 | _] = _Servers0 =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 1}])),
    ?assertEqual(ok, rpc:call(Server0, rabbit_queue_type_ra, add_member,
                              [<<"/">>, QQ, Server0, voter, 5000])),
    #{online := Onlines} = ?awaitMatch(#{online := [_One, _Two]},
                                       maps:from_list(rpc:call(Server0,
                                                               rabbit_quorum_queue,
                                                               infos,
                                                               [rabbit_misc:r(<<"/">>, queue, QQ)])),
                                       3000),
    Servers = lists:sort([Server0, Server1]),
    ?assertEqual(Servers, lists:sort(Onlines)).

delete_member_not_running(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    %% it should be possible to delete members that are not online (e.g. decomissioned)
    ?assertEqual(ok,
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, QQ, 'rabbit@burrow'])).

delete_member_classic(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    CQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0}, declare(Ch, CQ, [])),
    ?assertEqual({error, {unsupported, rabbit_classic_queue}},
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, CQ, Server])).

delete_member_wrong_type(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    SQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', SQ, 0, 0},
                 declare(Ch, SQ, [{<<"x-queue-type">>, longstr, <<"stream">>}])),
    ?assertEqual({error, {unsupported, rabbit_stream_queue}},
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, SQ, Server])).

delete_member_queue_not_found(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    ?assertEqual({error, not_found},
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, QQ, Server])).

delete_member(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    NServers = length(Servers),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(NServers, count_online_nodes(Server, <<"/">>, QQ), ?DEFAULT_AWAIT),
    await_cluster_change_permitted(Server, QQ),
    ?assertEqual(ok,
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, QQ, Server])).

delete_member_not_a_member(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    NServers = length(Servers),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(NServers, count_online_nodes(Server, <<"/">>, QQ), ?DEFAULT_AWAIT),
    await_cluster_change_permitted(Server, QQ),
    ?assertEqual(ok,
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, QQ, Server])),
    %% idempotent by design
    ?assertEqual(ok,
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, QQ, Server])).

delete_member_member_already_deleted(Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "the removed member can be the leader in mixed versions"};
        false ->
            delete_member_member_already_deleted_(Config)
    end.

delete_member_member_already_deleted_(Config) ->
    [Server, Server2] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    NServers = length(Servers),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(NServers, count_online_nodes(Server, <<"/">>, QQ), ?DEFAULT_AWAIT),
    await_cluster_change_permitted(Server, QQ),
    ServerId = {RaName, Server},
    ServerId2 = {RaName, Server2},
    %% use are APU directory to simulate situation where the ra:remove_server/2
    %% call timed out but later succeeded
    ?assertMatch(ok,
                 rpc:call(Server2, ra, leave_and_terminate,
                          [quorum_queues, ServerId, ServerId2])),

    %% idempotent by design
    ?assertEqual(ok,
                 rpc:call(Server, rabbit_queue_type_ra, delete_member,
                          [<<"/">>, QQ, Server2])),
    queue_utils:assert_number_of_replicas(
      Config, Server, <<"/">>, QQ, 1),
    ok.

%% A combined name (virtual host plus queue name) over 255 bytes does not fit
%% in an atom, so the Ra cluster name is generated at declaration time rather
%% than derived from the queue name.
long_name_member_management(Config) ->
    Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    [Server | _] = Servers,
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = binary:copy(<<"q">>, 255),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 1}])),
    ?assertMatch({error, {too_long, _}},
                 rabbit_queue_type_util:qname_to_internal_name(
                   rabbit_misc:r(<<"/">>, queue, QQ))),
    queue_utils:assert_number_of_replicas(Config, Server, <<"/">>, QQ, 1),

    {ok, Q} = rabbit_ct_broker_helpers:rpc(Config, Server, rabbit_amqqueue,
                                           lookup, [QQ, <<"/">>]),
    {RaName, _} = amqqueue:get_pid(Q),
    [Member] = rabbit_queue_type:get_nodes(Q),
    [NonMember] = Servers -- [Member],

    %% rabbitmq-queues grow
    ?assertMatch([{_, {ok, 2}}],
                 rpc:call(Server, rabbit_quorum_queue, grow,
                          [NonMember, <<"/">>, QQ, all])),
    queue_utils:assert_number_of_replicas(Config, Server, <<"/">>, QQ, 2),
    ?awaitMatch(true,
                rpc:call(Server, rabbit_queue_type_ra, all_members_stable,
                         [RaName, Servers]),
                ?DEFAULT_AWAIT),

    %% rabbitmq-diagnostics observer
    ?awaitMatch({[_ | _], undefined},
                rpc:call(Server, rabbit_observer_cli_quorum_queues, sheet_body,
                         [undefined]),
                ?DEFAULT_AWAIT),

    %% rabbitmq-queues shrink
    ?assertMatch([{_, {ok, 1}}],
                 rpc:call(Server, rabbit_queue_type_ra, delete_members,
                          [<<"/">>, QQ, NonMember, all])),
    queue_utils:assert_number_of_replicas(Config, Server, <<"/">>, QQ, 1),
    ok.

shrink_once_stable_after_grow(Config) ->
    Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    [Server | _] = Servers,
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 1}])),
    {ok, Q} = rabbit_ct_broker_helpers:rpc(Config, Server, rabbit_amqqueue,
                                           lookup, [QQ, <<"/">>]),
    {RaName, _} = amqqueue:get_pid(Q),
    [Member] = rabbit_queue_type:get_nodes(Q),
    [NonMember | _] = Servers -- [Member],
    [begin
         %% The previous shrink can still be waiting for its commit.
         ?awaitMatch([{_, {ok, 2}}],
                     rpc:call(Server, rabbit_quorum_queue, grow,
                              [NonMember, <<"/">>, QQ, all]),
                     ?DEFAULT_AWAIT),
         ?awaitMatch(true,
                     rpc:call(Server, rabbit_queue_type_ra, all_members_stable,
                              [RaName, [Member, NonMember]]),
                     ?DEFAULT_AWAIT),
         ?assertMatch([{_, {ok, 1}}],
                      rpc:call(Server, rabbit_queue_type_ra, delete_members,
                               [<<"/">>, QQ, NonMember, all]))
     end || _ <- lists:seq(1, 30)],
    ok.

delete_member_during_node_down(Config) ->
    [DownServer, Server, Remove] = Servers = rabbit_ct_broker_helpers:get_node_configs(
                                               Config, nodename),

    stop_node(Config, DownServer),
    Running = Servers -- [DownServer],
    assert_cluster_status({Servers, Servers, Running}, Running),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(2, count_online_nodes(Server, <<"/">>, QQ), ?DEFAULT_AWAIT),
    await_cluster_change_permitted(Server, QQ),
    ?assertEqual(ok, rpc:call(Server, rabbit_quorum_queue, delete_member,
                              [<<"/">>, QQ, Remove])),

    rabbit_ct_broker_helpers:start_node(Config, DownServer),
    ok.

%% These tests check if node removal would cause any queues to lose (or not lose)
%% their quorum. See rabbitmq/rabbitmq-cli#389 for background.

node_removal_is_quorum_critical(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    NServers = length(Servers),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QName = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(NServers, count_online_nodes(Server, <<"/">>, QName), ?DEFAULT_AWAIT),
    [begin
         Qs = rpc:call(S, rabbit_quorum_queue, list_with_minimum_quorum, []),
         ?assertEqual([QName], queue_names(Qs))
     end || S <- Servers].

declare_elects_leader_without_election_timeout(Config) ->
    [Server0, Server1] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    Vsn0 = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_fifo, version, []),
    Vsn1 = rabbit_ct_broker_helpers:rpc(Config, 1, rabbit_fifo, version, []),
    Leader = case Vsn0 > Vsn1 of
                 true -> Server1;
                 false -> Server0
             end,
    ?assertMatch({ok, _, {_, Leader}}, ra:members({ra_name(QQ), Server0})),
    [NonLeader] = [Server0, Server1] -- [Leader],
    ?assertEqual(#{pre_vote_elections => 0},
                 rabbit_ct_broker_helpers:rpc(
                   Config, NonLeader, ra_counters, counters,
                   [{ra_name(QQ), NonLeader}, [pre_vote_elections]])).

node_removal_is_not_quorum_critical(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QName = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server, <<"/">>, QName), ?DEFAULT_AWAIT),
    Qs = rpc:call(Server, rabbit_quorum_queue, list_with_minimum_quorum, []),
    ?assertEqual([], Qs).


report_members_exist(Config) ->
    ?assertEqual({ok, true},
                 rabbit_ct_broker_helpers:rpc(Config, 0, application, get_env,
                                              [ra, report_members_exist])).

declare_with_leftover_members(Config) ->
    [Server1, Server2, _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    RaName = ra_name(QQ),
    OldUIds = [rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName])
               || S <- Servers],

    %% remove the record only, and stop one of the members
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ok = rpc:call(Server1, rabbit_amqqueue, internal_delete, [Q, <<"tests">>]),
    ok = rpc:call(Server2, ra, stop_server, [quorum_queues, {RaName, Server2}]),

    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    NewUIds = [rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName])
               || S <- Servers],
    [?assertNotEqual(Old, New) || {Old, New} <- lists:zip(OldUIds, NewUIds)],
    [?assertNot(filelib:is_dir(
                  rpc:call(S, ra_env, server_data_dir, [quorum_queues, UId])))
     || {S, UId} <- lists:zip(Servers, OldUIds)],
    ok.

declare_with_terminating_member(Config) ->
    [Server1, Server2, _] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    %% Like a member that has unregistered its UId and has not exited yet.
    Pid = spawn(Server2, timer, sleep, [infinity]),
    true = rpc:call(Server2, erlang, register, [ra_name(QQ), Pid]),

    Self = self(),
    spawn(fun() -> Self ! {declare, catch declare(Ch, QQ, Args)} end),
    receive {declare, Early} -> ct:fail({declare_did_not_wait, Early})
    after 1000 -> ok
    end,
    exit(Pid, kill),
    receive
        {declare, Res} ->
            ?assertEqual({'queue.declare_ok', QQ, 0, 0}, Res)
    after 30000 ->
              ct:fail(no_declare)
    end,
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    ok.

delete_when_leader_exits(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),

    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc:call(Server1, meck, new, [ra, [passthrough, no_link, unstick]]),
    ok = rpc:call(Server1, meck, expect, [ra, delete_cluster, 2, {error, normal}]),
    try
        ?assertMatch(#'queue.delete_ok'{},
                     amqp_channel:call(Ch, #'queue.delete'{queue = QQ}))
    after
        ok = rpc:call(Server1, meck, unload, [ra])
    end,
    ?assertEqual({error, not_found},
                 rpc:call(Server1, rabbit_amqqueue, lookup,
                          [rabbit_misc:r(<<"/">>, queue, QQ)])),
    [?awaitMatch(undefined,
                 rpc:call(S, ra_directory, uid_of, [quorum_queues, ra_name(QQ)]),
                 ?DEFAULT_AWAIT)
     || S <- Servers],
    ok.

declare_when_leader_exits(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    [begin
         ok = rpc:call(S, meck, new, [ra, [passthrough, no_link, unstick]]),
         ok = rpc:call(S, meck, expect,
                       [ra, start_cluster,
                        fun(System, Confs, Timeout) ->
                                Res = meck:passthrough([System, Confs, Timeout]),
                                [Id | _] = [I || #{id := {_, N} = I} <- Confs,
                                                 N =:= node()],
                                ok = ra:stop_server(System, Id),
                                Res
                        end])
     end || S <- Servers],
    try
        ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                     declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]))
    after
        [ok = rpc:call(S, meck, unload, [ra]) || S <- Servers]
    end,
    publish(Ch, QQ),
    ?awaitMatch({#'basic.get_ok'{}, _},
                amqp_channel:call(Ch, #'basic.get'{queue = QQ, no_ack = true}),
                ?DEFAULT_AWAIT),
    ok.

delete_during_declare(Config) ->
    [Server1, Server2 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    ok = rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    ok = rpc:call(Server1, meck, new,
                  [rabbit_queue_type_util, [passthrough, no_link]]),
    ok = rpc:call(Server1, meck, expect,
                  [rabbit_queue_type_util, wait_for_projection,
                   fun(Node, Name) ->
                           timer:sleep(3000),
                           meck:passthrough([Node, Name])
                   end]),
    try
        Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server1),
        Self = self(),
        spawn(fun() ->
                      Self ! {declare,
                              catch declare(Ch1, QQ, [{<<"x-queue-type">>,
                                                       longstr, <<"quorum">>}])}
              end),
        ?awaitMatch({ok, _}, rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
                    ?DEFAULT_AWAIT),
        Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
        ?assertMatch(#'queue.delete_ok'{},
                     amqp_channel:call(Ch2, #'queue.delete'{queue = QQ})),
        receive
            {declare, Res} ->
                ?assertMatch({'EXIT', {{shutdown, {server_initiated_close, 404, _}}, _}},
                             Res)
        after 30000 ->
                  ct:fail(no_declare)
        end
    after
        ok = rpc:call(Server1, meck, unload, [rabbit_queue_type_util])
    end,
    ?assertEqual({error, not_found},
                 rpc:call(Server1, rabbit_amqqueue, lookup, [QName])),
    [?awaitMatch(undefined,
                 rpc:call(S, ra_directory, uid_of, [quorum_queues, ra_name(QQ)]),
                 ?DEFAULT_AWAIT)
     || S <- Servers],
    ok.

stale_declare_keeps_redeclared_queue(Config) ->
    stale_declare_keeps_redeclared_queue(Config, false).

%% Ra versions without `ra:force_delete_server/4` fail with `undef`.
stale_declare_with_older_ra_keeps_redeclared_queue(Config) ->
    stale_declare_keeps_redeclared_queue(Config, true).

stale_declare_keeps_redeclared_queue(Config, OlderRa) ->
    [Server1, Server2 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    ok = rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    OlderRa andalso
        begin
            ok = rpc:call(Server1, meck, new, [ra, [passthrough, no_link, unstick]]),
            ok = rpc:call(Server1, meck, expect,
                          [ra, force_delete_server, 4,
                           {badrpc, {'EXIT', {undef, []}}}])
        end,
    ok = rpc:call(Server1, meck, new,
                  [rabbit_queue_type_util, [passthrough, no_link]]),
    ok = rpc:call(Server1, meck, expect,
                  [rabbit_queue_type_util, wait_for_projection,
                   fun(Node, Name) ->
                           timer:sleep(5000),
                           meck:passthrough([Node, Name])
                   end]),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    try
        Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server1),
        Self = self(),
        spawn(fun() -> Self ! {declare, catch declare(Ch1, QQ, Args)} end),
        ?awaitMatch({ok, _}, rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
                    ?DEFAULT_AWAIT),
        ?assertMatch(#'queue.delete_ok'{},
                     amqp_channel:call(Ch2, #'queue.delete'{queue = QQ})),
        ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch2, QQ, Args)),
        receive
            {declare, Res} ->
                ?assertMatch({'EXIT', {{shutdown, {server_initiated_close, 404, _}}, _}},
                             Res)
        after 30000 ->
                  ct:fail(no_declare)
        end
    after
        ok = rpc:call(Server1, meck, unload, [rabbit_queue_type_util]),
        OlderRa andalso rpc:call(Server1, meck, unload, [ra])
    end,
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    #{nodes := UIds} = amqqueue:get_type_state(Q),
    [?assertEqual(maps:get(S, UIds),
                  rpc:call(S, ra_directory, uid_of, [quorum_queues, ra_name(QQ)]))
     || S <- Servers],
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    ok.

stale_declare_without_uids_keeps_members(Config) ->
    [Server1, Server2 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    ?assertNot(rabbit_ct_broker_helpers:is_feature_flag_enabled(
                 Config, track_qq_members_uids)),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    RaName = ra_name(QQ),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    ok = rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    ok = rpc:call(Server1, meck, new,
                  [rabbit_queue_type_util, [passthrough, no_link]]),
    ok = rpc:call(Server1, meck, expect,
                  [rabbit_queue_type_util, wait_for_projection,
                   fun(Node, Name) ->
                           timer:sleep(5000),
                           meck:passthrough([Node, Name])
                   end]),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    UIds = try
               Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server1),
               Self = self(),
               spawn(fun() -> Self ! {declare, catch declare(Ch1, QQ, Args)} end),
               ?awaitMatch({ok, _},
                           rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
                           ?DEFAULT_AWAIT),
               ?assertMatch(#'queue.delete_ok'{},
                            amqp_channel:call(Ch2, #'queue.delete'{queue = QQ})),
               ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                            declare(Ch2, QQ, Args)),
               ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ),
                           ?DEFAULT_AWAIT),
               Redeclared = [rpc:call(S, ra_directory, uid_of,
                                      [quorum_queues, RaName])
                             || S <- Servers],
               ?assert(lists:all(fun erlang:is_binary/1, Redeclared)),
               receive
                   {declare, _} -> ok
               after 30000 ->
                         ct:fail(no_declare)
               end,
               Redeclared
           after
               ok = rpc:call(Server1, meck, unload, [rabbit_queue_type_util])
           end,
    ?assertEqual(UIds, [rpc:call(S, ra_directory, uid_of,
                                 [quorum_queues, RaName])
                        || S <- Servers]),
    ok.

concurrent_add_member_without_uids(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    ?assertNot(rabbit_ct_broker_helpers:is_feature_flag_enabled(
                 Config, track_qq_members_uids)),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    RaName = ra_name(QQ),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 2}])),
    ?awaitMatch(2, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    [Other] = Servers -- rpc:call(Server1, rabbit_amqqueue, get_quorum_nodes, [Q]),
    Self = self(),
    ok = rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    ok = rpc:call(Server1, meck, new, [ra, [passthrough, no_link, unstick]]),
    ok = rpc:call(Server1, meck, expect,
                  [ra, add_member,
                   fun(Members, ServerIdSpec, Timeout) ->
                           Self ! {add_member, self()},
                           receive continue -> ok end,
                           meck:passthrough([Members, ServerIdSpec, Timeout])
                   end]),
    try
        spawn(fun() ->
                      Self ! {first,
                              rpc:call(Server1, rabbit_quorum_queue, add_member,
                                       [<<"/">>, QQ, Other, 30000])}
              end),
        Adder = receive
                    {add_member, Pid} -> Pid;
                    {first, Early} -> ct:fail({first_add_member, Early})
                after 30000 ->
                          ct:fail(no_add_member)
                end,
        UId = rpc:call(Other, ra_directory, uid_of, [quorum_queues, RaName]),
        ?assert(is_binary(UId)),
        ?assertMatch({error, _},
                     rpc:call(Server1, rabbit_quorum_queue, add_member,
                              [<<"/">>, QQ, Other, 30000], 15000)),
        ?assertEqual(UId,
                     rpc:call(Other, ra_directory, uid_of, [quorum_queues, RaName])),
        Adder ! continue,
        receive
            {first, Res} -> ?assertEqual(ok, Res)
        after 30000 ->
                  ct:fail(no_first_add_member)
        end
    after
        rpc:call(Server1, meck, unload, [ra])
    end,
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    ok.

declare_cluster_not_formed(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    [begin
         ok = rpc:call(S, meck, new, [ra, [passthrough, no_link, unstick]]),
         ok = rpc:call(S, meck, expect,
                       [ra, start_cluster, 3, {error, cluster_not_formed}])
     end || S <- Servers],
    try
        ?assertExit({{shutdown, {server_initiated_close, 405, _}}, _},
                    declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]))
    after
        [ok = rpc:call(S, meck, unload, [ra]) || S <- Servers]
    end,
    ?assertEqual({error, not_found},
                 rpc:call(Server1, rabbit_amqqueue, lookup,
                          [rabbit_misc:r(<<"/">>, queue, QQ)])),
    ok.

add_member_when_cluster_deleted(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 2}])),
    ?awaitMatch(2, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    [Other] = Servers -- rpc:call(Server1, rabbit_amqqueue, get_quorum_nodes, [Q]),

    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc:call(Server1, meck, new, [ra, [passthrough, no_link, unstick]]),
    ok = rpc:call(Server1, meck, expect,
                  [ra, leader_query, 3, {error, {shutdown, delete}}]),
    try
        ?assertEqual({error, {shutdown, delete}},
                     rpc:call(Server1, rabbit_quorum_queue, add_member,
                              [<<"/">>, QQ, Other, 30000]))
    after
        ok = rpc:call(Server1, meck, unload, [ra])
    end,
    ?assertEqual(undefined,
                 rpc:call(Other, ra_directory, uid_of, [quorum_queues, ra_name(QQ)])),
    ?awaitMatch(false,
                begin
                    {ok, Q1} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
                    lists:member(Other, rpc:call(Server1, rabbit_amqqueue,
                                                 get_quorum_nodes, [Q1]))
                end, ?DEFAULT_AWAIT),
    ok.

add_member_keeps_member_when_outcome_unknown(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 2}])),
    ?awaitMatch(2, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    [Other] = Servers -- rpc:call(Server1, rabbit_amqqueue, get_quorum_nodes, [Q]),

    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc:call(Server1, meck, new, [ra, [passthrough, no_link, unstick]]),
    ok = rpc:call(Server1, meck, expect, [ra, leader_query, 3, {error, noproc}]),
    ok = rpc:call(Server1, meck, expect,
                  [ra, remove_member, fun(_, Id) -> {timeout, Id} end]),
    try
        ?assertEqual({error, noproc},
                     rpc:call(Server1, rabbit_quorum_queue, add_member,
                              [<<"/">>, QQ, Other, 30000]))
    after
        ok = rpc:call(Server1, meck, unload, [ra])
    end,
    ?assert(is_binary(rpc:call(Other, ra_directory, uid_of,
                               [quorum_queues, ra_name(QQ)]))),
    {ok, Members, _} = rpc:call(Server1, ra, members, [{ra_name(QQ), Server1}]),
    ?assert(lists:member({ra_name(QQ), Other}, Members)),
    ok.

add_member_with_leftover_member(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 2}])),
    ?awaitMatch(2, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    QNodes = rpc:call(Server1, rabbit_amqqueue, get_quorum_nodes, [Q]),
    [Other] = Servers -- QNodes,
    RaName = ra_name(QQ),

    %% a running server with the queue's name and a different UId
    LeftoverId = {RaName, Other},
    ok = rpc:call(Other, ra, start_server,
                  [quorum_queues, RaName, LeftoverId,
                   {simple, fun erlang:max/2, 0}, [LeftoverId]]),
    LeftoverUId = rpc:call(Other, ra_directory, uid_of, [quorum_queues, RaName]),

    ?assertEqual(ok, rpc:call(Server1, rabbit_quorum_queue, add_member,
                              [<<"/">>, QQ, Other, 30000])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    {ok, Q1} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    #{nodes := #{Other := UId}} = amqqueue:get_type_state(Q1),
    ?assertNotEqual(LeftoverUId, UId),
    ?assertEqual(UId, rpc:call(Other, ra_directory, uid_of, [quorum_queues, RaName])),
    ok.

stale_add_member_keeps_member(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 2}])),
    ?awaitMatch(2, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Stale} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    [Other] = Servers -- rpc:call(Server1, rabbit_amqqueue, get_quorum_nodes, [Stale]),
    ?assertEqual(ok, rpc:call(Server1, rabbit_quorum_queue, add_member,
                              [<<"/">>, QQ, Other, 30000])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    UId = rpc:call(Other, ra_directory, uid_of, [quorum_queues, ra_name(QQ)]),

    ?assertMatch({error, _}, rpc:call(Server1, rabbit_quorum_queue, add_member,
                                      [Stale, Other, promotable, 30000])),
    ?assertEqual(UId, rpc:call(Other, ra_directory, uid_of,
                               [quorum_queues, ra_name(QQ)])),
    ?assertEqual(3, count_online_nodes(Server1, <<"/">>, QQ)),
    ok.

boot_deletes_leftover_members(Config) ->
    %% In mixed versions the second node runs the older version, which has no
    %% boot sweep.
    [Server1, _, Server3] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    Unlisted = <<QQ/binary, "-unlisted">>,
    Kept = <<QQ/binary, "-kept">>,
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    [begin
         ?assertEqual({'queue.declare_ok', Q, 0, 0}, declare(Ch, Q, Args)),
         ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, Q), ?DEFAULT_AWAIT)
     end || Q <- [QQ, Unlisted, Kept]],
    UIdOn3 = fun(Q) ->
                     rpc:call(Server3, ra_directory, uid_of,
                              [quorum_queues, ra_name(Q)])
             end,
    DataDir = fun(UId) ->
                      rpc:call(Server3, ra_env, server_data_dir,
                               [quorum_queues, UId])
              end,
    KeptUId = UIdOn3(Kept),
    [DeletedDir, UnlistedDir, KeptDir] =
        [DataDir(UIdOn3(Q)) || Q <- [QQ, Unlisted, Kept]],
    StrayDir = filename:join(filename:dirname(KeptDir), "STRAYUID"),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server3),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    ok = rpc:call(Server1, rabbit_quorum_queue, delete_member,
                  [<<"/">>, Unlisted, Server3]),
    ok = filelib:ensure_dir(filename:join(StrayDir, "config")),
    {ok, _} = file:copy(filename:join(KeptDir, "config"),
                        filename:join(StrayDir, "config")),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server3),

    ?assertEqual(undefined, UIdOn3(QQ)),
    ?assertEqual(undefined, UIdOn3(Unlisted)),
    ?assertEqual(KeptUId, UIdOn3(Kept)),
    [?assertNot(filelib:is_dir(Dir))
     || Dir <- [DeletedDir, UnlistedDir, StrayDir]],
    ?assert(filelib:is_dir(KeptDir)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, Kept), ?DEFAULT_AWAIT),
    [amqp_channel:call(Ch, #'queue.delete'{queue = Q}) || Q <- [Unlisted, Kept]],
    ok.

cleanup_data_dir_needs_metadata_store(Config) ->
    [Server1 | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    RaName = ra_name(QQ),
    UId = rpc:call(Server1, ra_directory, uid_of, [quorum_queues, RaName]),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup,
                       [rabbit_misc:r(<<"/">>, queue, QQ)]),
    ok = rpc:call(Server1, rabbit_amqqueue, internal_delete, [Q, <<"tests">>]),

    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc:call(Server1, meck, new, [rabbit_khepri, [passthrough, no_link]]),
    ok = rpc:call(Server1, meck, expect,
                  [rabbit_khepri, fence, fun(_) -> {error, timeout} end]),
    try
        ?assertEqual(ok, rpc:call(Server1, rabbit_quorum_queue, cleanup_data_dir, [])),
        ?assertEqual(UId, rpc:call(Server1, ra_directory, uid_of, [quorum_queues, RaName])),
        ok = rpc:call(Server1, meck, expect,
                      [rabbit_khepri, fence, fun(_) -> ok end]),
        ok = rpc:call(Server1, meck, expect,
                      [rabbit_khepri, get_many, fun(_) -> {error, timeout} end]),
        ?assertEqual(ok, rpc:call(Server1, rabbit_quorum_queue, cleanup_data_dir, [])),
        ?assertEqual(UId, rpc:call(Server1, ra_directory, uid_of, [quorum_queues, RaName]))
    after
        ok = rpc:call(Server1, meck, unload, [rabbit_khepri])
    end,
    ?assertEqual(ok, rpc:call(Server1, rabbit_quorum_queue, cleanup_data_dir, [])),
    ?assertEqual(undefined, rpc:call(Server1, ra_directory, uid_of, [quorum_queues, RaName])),
    ok.

delete_while_being_deleted(Config) ->
    [Server1, Server2, _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>},
            {<<"x-quorum-initial-group-size">>, long, 2}],
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(2, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    [Other] = Servers -- rpc:call(Server1, rabbit_amqqueue, get_quorum_nodes, [Q]),
    Owner = rpc:call(Server2, erlang, spawn, [timer, sleep, [infinity]]),
    mark_deleting(Server1, QName, Owner),

    {ok, DeletingQ} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual([{state, deleting}],
                 rpc:call(Server1, rabbit_amqqueue, info, [DeletingQ, [state]])),
    ?assertExit({{shutdown, {server_initiated_close, 404, _}}, _},
                declare(rabbit_ct_client_helpers:open_channel(Config, Server1),
                        QQ, Args)),
    ?assertEqual({error, queue_being_deleted},
                 rpc:call(Server1, rabbit_quorum_queue, add_member,
                          [<<"/">>, QQ, Other, 30000])),

    Self = self(),
    spawn(fun() ->
                  Self ! {delete,
                          amqp_channel:call(Ch, #'queue.delete'{queue = QQ})}
          end),
    receive {delete, Early} -> ct:fail({delete_did_not_wait, Early})
    after 1000 -> ok
    end,
    ?assertMatch({ok, _}, rpc:call(Server1, rabbit_amqqueue, lookup, [QName])),

    exit(Owner, kill),
    receive
        {delete, Res} ->
            ?assertMatch(#'queue.delete_ok'{}, Res)
    after 30000 ->
              ct:fail(no_delete)
    end,
    ?assertEqual({error, not_found},
                 rpc:call(Server1, rabbit_amqqueue, lookup, [QName])),
    RaName = ra_name(QQ),
    [?awaitMatch(undefined,
                 rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName]),
                 ?DEFAULT_AWAIT)
     || S <- Servers],
    ok.

concurrent_deletes(Config) ->
    [Server1 | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),

    Self = self(),
    ok = rabbit_ct_broker_helpers:setup_meck(Config),
    ok = rpc:call(Server1, meck, new, [ra, [passthrough, no_link]]),
    ok = rpc:call(Server1, meck, expect,
                  [ra, delete_cluster,
                   fun(Servers, Timeout) ->
                           Self ! {delete_cluster, self()},
                           receive continue -> ok end,
                           meck:passthrough([Servers, Timeout])
                   end]),
    try
        ChA = rabbit_ct_client_helpers:open_channel(Config, Server1),
        spawn(fun() ->
                      Self ! {first_delete,
                              amqp_channel:call(ChA, #'queue.delete'{queue = QQ})}
              end),
        Owner = receive {delete_cluster, Pid} -> Pid
                after 30000 -> ct:fail(no_delete_cluster)
                end,
        {ok, DeletingQ} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
        ?assertEqual(deleting, amqqueue:get_state(DeletingQ)),
        ?assertMatch(#{deleting_owner := Owner},
                     amqqueue:get_type_state(DeletingQ)),
        ChB = rabbit_ct_client_helpers:open_channel(Config, Server1),
        spawn(fun() ->
                      Self ! {second_delete,
                              amqp_channel:call(ChB, #'queue.delete'{queue = QQ})}
              end),
        receive {second_delete, Early} -> ct:fail({delete_did_not_wait, Early})
        after 1000 -> ok
        end,
        Owner ! continue,
        [receive
             {Tag, Res} ->
                 ?assertMatch(#'queue.delete_ok'{}, Res)
         after 30000 ->
                   ct:fail({no_reply, Tag})
         end || Tag <- [first_delete, second_delete]]
    after
        ok = rpc:call(Server1, meck, unload, [ra])
    end,

    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(live, amqqueue:get_state(Q)),
    ?assertNot(maps:is_key(deleting_owner, amqqueue:get_type_state(Q))),
    ok.

stale_delete_after_redeclare(Config) ->
    [Server1, Server2, _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server2),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch2, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    RaName = ra_name(QQ),
    UIds = fun() ->
                   [rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName])
                    || S <- Servers]
           end,
    OldUIds = UIds(),

    StaleDelete = start_held_queue_delete(Config, Server1, QQ),
    try
        ?assertMatch(#'queue.delete_ok'{},
                     amqp_channel:call(Ch2, #'queue.delete'{queue = QQ})),
        ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch2, QQ, Args)),
        ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT)
    after
        ?assertMatch(#'queue.delete_ok'{}, finish_held_operation(StaleDelete))
    end,

    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(live, amqqueue:get_state(Q)),
    NewUIds = UIds(),
    [?assertNotEqual(Old, New) || {Old, New} <- lists:zip(OldUIds, NewUIds)],
    ?assertEqual(3, count_online_nodes(Server1, <<"/">>, QQ)),
    ok.

declare_finishes_delete(Config) ->
    [Server1, Server2, _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    RaName = ra_name(QQ),
    UIds = fun() ->
                   [rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName])
                    || S <- Servers]
           end,
    OldUIds = UIds(),
    Owner = rpc:call(Server2, erlang, spawn, [fun() -> ok end]),
    mark_deleting(Server1, QName, Owner),

    ?assertExit({{shutdown, {server_initiated_close, 404, _}}, _},
                amqp_channel:call(
                  rabbit_ct_client_helpers:open_channel(Config, Server1),
                  #'queue.declare'{queue = QQ, passive = true, durable = true,
                                   arguments = Args})),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(live, amqqueue:get_state(Q)),
    NewUIds = UIds(),
    [?assertNotEqual(Old, New) || {Old, New} <- lists:zip(OldUIds, NewUIds)],
    ok.

vhost_delete_finishes_delete(Config) ->
    [Server1, Server2, _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    VHost = <<"vhost_delete_finishes_delete">>,
    User = ?config(rmq_username, Config),
    ok = rabbit_ct_broker_helpers:add_vhost(Config, Server1, VHost, User),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),
    QQ = ?config(queue_name, Config),
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Server1, VHost),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    amqp_connection:close(Conn),
    ?awaitMatch(3, count_online_nodes(Server1, VHost, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(VHost, queue, QQ),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    {RaName, _} = amqqueue:get_pid(Q),
    Owner = rpc:call(Server2, erlang, spawn, [fun() -> ok end]),
    mark_deleting(Server1, QName, Owner),

    ?assertEqual(ok, rpc:call(Server1, rabbit_vhost, delete, [VHost, User])),
    [?awaitMatch(undefined,
                 rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName]),
                 ?DEFAULT_AWAIT)
     || S <- Servers],
    ok.

%% A member node whose Ra does not have `ra:force_delete_server/4' is
%% deleted by name. A delete must not wait for it forever.
delete_with_hanging_member_node(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    {_, LeaderNode} = amqqueue:get_pid(Q),
    [Hanging | _] = Servers -- [Server1, LeaderNode],

    ok = rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    ok = rpc:call(Server1, meck, new, [ra, [passthrough, no_link]]),
    ok = rpc:call(Server1, meck, expect,
                  [ra, force_delete_server,
                   fun(_System, _ServerId, _UId, _Timeout) ->
                           {badrpc, {'EXIT', {undef, []}}}
                   end]),
    ok = rpc:call(Hanging, meck, new, [ra_server_sup_sup, [passthrough, no_link]]),
    ok = rpc:call(Hanging, meck, expect,
                  [ra_server_sup_sup, prepare_server_stop_rpc,
                   fun(_System, _Name) -> timer:sleep(infinity) end]),
    Self = self(),
    try
        spawn(fun() ->
                      Self ! {delete,
                              amqp_channel:call(Ch, #'queue.delete'{queue = QQ})}
              end),
        receive
            {delete, Res} ->
                ?assertMatch(#'queue.delete_ok'{}, Res)
        after 90000 ->
                  ct:fail(delete_did_not_return)
        end
    after
        ok = rpc:call(Server1, meck, unload, [ra]),
        ok = rpc:call(Hanging, meck, unload, [ra_server_sup_sup])
    end,
    ?assertEqual({error, not_found},
                 rpc:call(Server1, rabbit_amqqueue, lookup, [QName])),
    ok.

delete_after_owner_node_restart(Config) ->
    [Server1, Server2, _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Owner = rpc:call(Server2, erlang, spawn, [timer, sleep, [infinity]]),
    mark_deleting(Server1, QName, Owner),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server2),
    ?assertExit({{shutdown, {server_initiated_close, 405, _}}, _},
                amqp_channel:call(
                  rabbit_ct_client_helpers:open_channel(Config, Server1),
                  #'queue.delete'{queue = QQ})),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server2),

    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch2, #'queue.delete'{queue = QQ})),
    ?assertEqual({error, not_found},
                 rpc:call(Server1, rabbit_amqqueue, lookup, [QName])),
    RaName = ra_name(QQ),
    [?awaitMatch(undefined,
                 rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName]),
                 ?DEFAULT_AWAIT)
     || S <- Servers],
    ok.

deleting_survives_leader_change(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Owner = rpc:call(Server1, erlang, spawn, [timer, sleep, [infinity]]),
    mark_deleting(Server1, QName, Owner),

    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    {RaName, LeaderNode} = amqqueue:get_pid(Q),
    [NewLeaderNode | _] = Servers -- [LeaderNode],
    ok = rpc:call(Server1, ra, transfer_leadership,
                  [{RaName, LeaderNode}, {RaName, NewLeaderNode}]),
    LeaderInRecord = fun() ->
                             {ok, Q1} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
                             element(2, amqqueue:get_pid(Q1))
                     end,
    ?awaitMatch(NewLeaderNode, LeaderInRecord(), ?DEFAULT_AWAIT),
    {ok, Q2} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(deleting, amqqueue:get_state(Q2)),

    exit(Owner, kill),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    ok.

deleting_queue_is_not_routed(Config) ->
    [Server1 | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Owner = rpc:call(Server1, erlang, spawn, [timer, sleep, [infinity]]),
    mark_deleting(Server1, QName, Owner),

    amqp_channel:register_return_handler(Ch, self()),
    publish_mandatory(Ch, QQ),
    receive
        {#'basic.return'{reply_code = 312, routing_key = QQ}, _} ->
            ok
    after 5000 ->
              ct:fail(no_basic_return)
    end,

    exit(Owner, kill),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    ok.

enable_deleting_state(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    ?assertNot(rabbit_ct_broker_helpers:is_feature_flag_enabled(
                 Config, quorum_queue_deleting_state)),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    amqp_channel:register_return_handler(Ch, self()),
    publish_mandatory(Ch, QQ),
    true = amqp_channel:wait_for_confirms(Ch, 5),

    case rabbit_ct_broker_helpers:enable_feature_flag(
           Config, quorum_queue_deleting_state) of
        ok ->
            [?awaitMatch(undefined,
                         rpc:call(S, ets, info, [rabbit_khepri_queue_target]),
                         ?DEFAULT_AWAIT)
             || S <- Servers],
            publish_mandatory(Ch, QQ),
            true = amqp_channel:wait_for_confirms(Ch, 5),
            receive
                {#'basic.return'{}, _} = Return -> ct:fail({returned, Return})
            after 0 ->
                      ok
            end,
            wait_for_messages_ready(Servers, ra_name(QQ), 2),

            Owner = rpc:call(Server1, erlang, spawn, [timer, sleep, [infinity]]),
            mark_deleting(Server1, QName, Owner),
            publish_mandatory(Ch, QQ),
            receive
                {#'basic.return'{reply_code = 312}, _} -> ok
            after 5000 ->
                      ct:fail(no_basic_return)
            end,
            exit(Owner, kill),
            ?assertMatch(#'queue.delete_ok'{},
                         amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
            ok;
        {skip, _} = Skip ->
            Skip
    end.

publish_mandatory(Ch, QQ) ->
    ok = amqp_channel:call(Ch, #'basic.publish'{routing_key = QQ,
                                                mandatory = true},
                           #amqp_msg{payload = <<"msg">>}).

mark_deleting(Server, QName, Owner) ->
    {ok, Q} = rpc:call(Server, rabbit_amqqueue, lookup, [QName]),
    Q1 = amqqueue:set_state(
           amqqueue:update_type_state(
             Q, fun(TS) -> TS#{deleting_owner => Owner} end),
           deleting),
    ok = rpc:call(Server, rabbit_db_queue, set, [Q1]),
    ?awaitMatch({ok, Q1}, rpc:call(Server, rabbit_amqqueue, lookup, [QName]),
                ?DEFAULT_AWAIT),
    ok.

cleanup_data_dir(Config) ->
    %% With Khepri this test needs to run in a 3-node cluster, otherwise the queue can't
    %% be deleted in minority
    %%
    %% This test is slow, but also checks that we handle properly errors when
    %% trying to delete a queue in minority. A case clause there had gone
    %% previously unnoticed.

    [Server2, Server1, Server3] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),

    UId1 = proplists:get_value(ra_name(QQ), rpc:call(Server1, ra_directory, list_registered, [quorum_queues])),
    UId2 = proplists:get_value(ra_name(QQ), rpc:call(Server2, ra_directory, list_registered, [quorum_queues])),
    DataDir1 = rpc:call(Server1, ra_env, server_data_dir, [quorum_queues, UId1]),
    DataDir2 = rpc:call(Server2, ra_env, server_data_dir, [quorum_queues, UId2]),
    ?assert(filelib:is_dir(DataDir1)),
    ?assert(filelib:is_dir(DataDir2)),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server2),
    assert_cluster_status({Servers, Servers, [Server1, Server3]}, [Server1]),

    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    %% data dir 1 should be force deleted at this point
    ?assert(not filelib:is_dir(DataDir1)),
    ?assert(filelib:is_dir(DataDir2)),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server2),
    assert_clustered(Servers),

    ?assertEqual(ok,
                 rpc:call(Server2, rabbit_quorum_queue, cleanup_data_dir, [])),
    ?awaitMatch(false, filelib:is_dir(DataDir2), 30000),
    ok.

partitioned_publisher(Config) ->
    [Node0, Node1, Node2] = Nodes =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch0 = rabbit_ct_client_helpers:open_channel(Config, Node0),
    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Node1),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch1, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    {ok, _, {_, Node1}} = ra:members({RaName, Node1}),

    #'confirm.select_ok'{} = amqp_channel:call(Ch0, #'confirm.select'{}),
    #'confirm.select_ok'{} = amqp_channel:call(Ch1, #'confirm.select'{}),
    %% first publish with confirm
    publish_confirm(Ch0, QQ),

    %% then partition
    rabbit_ct_broker_helpers:block_traffic_between(Node0, Node1),
    rabbit_ct_broker_helpers:block_traffic_between(Node0, Node2),

    %% check that we can still publish from another channel that is on the
    %% majority side
    publish_confirm(Ch1, QQ),

    %% publish one from partitioned node that will not go through
    publish(Ch0, QQ),

    %% wait for disconnections
    rabbit_ct_helpers:await_condition(
      fun() ->
              ConnectedNodes = erpc:call(Node0, erlang, nodes, []),
              not lists:member(Node1, ConnectedNodes)
      end, 30000),

    flush(10),

    %% then heal the partition
    rabbit_ct_broker_helpers:allow_traffic_between(Node0, Node1),
    rabbit_ct_broker_helpers:allow_traffic_between(Node0, Node2),

    publish(Ch0, QQ),
    wait_for_messages_ready(Nodes, RaName, 4),
    ok.

redeclare_after_partial_delete(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, quorum_queue_deleting_state) of
        true ->
            redeclare_after_partial_delete_(Config);
        false ->
            {skip, "requires the quorum_queue_deleting_state feature flag"}
    end.

redeclare_after_partial_delete_(Config) ->
    [Server1, Server2, Server3] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    RaName = ra_name(QQ),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    [publish(Ch, QQ, <<"old">>) || _ <- lists:seq(1, 3)],
    true = amqp_channel:wait_for_confirms(Ch, 5),

    partition(Config, Server3),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    {ok, Deleting} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(deleting, amqqueue:get_state(Deleting)),

    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    {NewRaName, _} = amqqueue:get_pid(Q),
    ?assertNotEqual(RaName, NewRaName),
    publish(Ch, QQ, <<"new">>),
    true = amqp_channel:wait_for_confirms(Ch, 5),

    heal(Config, Server3),
    ?assert(is_binary(rpc:call(Server3, ra_directory, uid_of,
                               [quorum_queues, RaName]))),
    timer:sleep(5000),
    wait_for_messages_ready([Server1, Server2], NewRaName, 1),
    ?assertEqual(3, num_ready_messages({RaName, Server3})),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"new">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = QQ, no_ack = true})),
    ?assertMatch(#'basic.get_empty'{},
                 amqp_channel:call(Ch, #'basic.get'{queue = QQ, no_ack = true})),

    ok = rabbit_ct_broker_helpers:stop_node(Config, Server3),
    ok = rabbit_ct_broker_helpers:start_node(Config, Server3),
    ?assertEqual(undefined, rpc:call(Server3, ra_directory, uid_of,
                                     [quorum_queues, RaName])),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    ok.

delete_redeclared_deletes_leftovers(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, quorum_queue_deleting_state) of
        true ->
            delete_redeclared_deletes_leftovers_(Config);
        false ->
            {skip, "requires the quorum_queue_deleting_state feature flag"}
    end.

delete_redeclared_deletes_leftovers_(Config) ->
    [Server1, _, Server3] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    RaName = ra_name(QQ),
    OldUId = rpc:call(Server3, ra_directory, uid_of, [quorum_queues, RaName]),

    partition(Config, Server3),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertMatch(#{leftovers := [{{RaName, Server3}, OldUId}]},
                 amqqueue:get_type_state(Q)),

    %% The leftover is still out of reach, so the record is kept.
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    {ok, Deleting} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(deleting, amqqueue:get_state(Deleting)),
    ?assertMatch(#{leftovers := [_ | _]}, amqqueue:get_type_state(Deleting)),

    %% Another queue type cannot take over the delete.
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertExit({{shutdown, {server_initiated_close, 405, _}}, _},
                declare(Ch2, QQ, [{<<"x-queue-type">>, longstr, <<"classic">>}])),

    %% The queue that is being deleted is not counted again by its declare.
    ok = rabbit_ct_broker_helpers:set_vhost_limit(
           Config, Server1, <<"/">>, max_queues, 1),
    Ch3 = rabbit_ct_client_helpers:open_channel(Config, Server1),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch3, QQ, Args)),
    ok = rabbit_ct_broker_helpers:clear_vhost_limit(Config, Server1, <<"/">>),
    {ok, Q3} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertNotMatch({RaName, _}, amqqueue:get_pid(Q3)),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch3, #'queue.delete'{queue = QQ})),

    heal(Config, Server3),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    {ok, Q2} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertMatch({RaName, _}, amqqueue:get_pid(Q2)),
    ?assertNot(maps:is_key(leftovers, amqqueue:get_type_state(Q2))),
    #{nodes := UIds} = amqqueue:get_type_state(Q2),
    ?awaitMatch(UIds,
                maps:from_list(
                  [{S, rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName])}
                   || S <- Servers]),
                ?DEFAULT_AWAIT),
    ?assertNotEqual(OldUId, maps:get(Server3, UIds)),
    ok.

declare_after_partial_delete_and_heal(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, track_qq_members_uids) of
        true ->
            declare_after_partial_delete_and_heal_(Config);
        false ->
            {skip, "requires the track_qq_members_uids feature flag"}
    end.

declare_after_partial_delete_and_heal_(Config) ->
    [Server1, _, Server3] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    RaName = ra_name(QQ),
    publish(Ch, QQ, <<"old">>),
    wait_for_messages_ready([Server1], RaName, 1),

    partition(Config, Server3),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    heal(Config, Server3),

    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    {ok, Q} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertMatch({RaName, _}, amqqueue:get_pid(Q)),
    #{nodes := UIds} = amqqueue:get_type_state(Q),
    ?awaitMatch(UIds,
                maps:from_list(
                  [{S, rpc:call(S, ra_directory, uid_of, [quorum_queues, RaName])}
                   || S <- Servers]),
                ?DEFAULT_AWAIT),
    ?assertMatch(#'basic.get_empty'{},
                 amqp_channel:call(Ch, #'basic.get'{queue = QQ, no_ack = true})),
    ok.

delete_during_add_member(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, quorum_queue_deleting_state) of
        true ->
            delete_during_add_member_(Config);
        false ->
            {skip, "requires the quorum_queue_deleting_state feature flag"}
    end.

delete_during_add_member_(Config) ->
    [Server1, _, Server3] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>}],
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(Ch, QQ, Args)),
    ?awaitMatch(3, count_online_nodes(Server1, <<"/">>, QQ), ?DEFAULT_AWAIT),
    RaName = ra_name(QQ),
    %% A new leader rejects membership changes until it has committed an entry.
    ?awaitMatch(ok, rpc:call(Server1, rabbit_quorum_queue, delete_member,
                             [<<"/">>, QQ, Server3]),
                ?DEFAULT_AWAIT),

    %% The add is held after Ra applies it, before it lists the member in `nodes`.
    Add = start_held_member_change(
            Config, Server1,
            fun() ->
                    rabbit_quorum_queue:add_member(<<"/">>, QQ, Server3, voter, 30000)
            end),
    UId = rpc:call(Server3, ra_directory, uid_of, [quorum_queues, RaName]),
    ?assert(is_binary(UId)),

    partition(Config, Server3),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    {ok, Deleting} = rpc:call(Server1, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(deleting, amqqueue:get_state(Deleting)),
    ?assertMatch(#{leftovers := [{{RaName, Server3}, UId}]},
                 amqqueue:get_type_state(Deleting)),

    ?assertEqual({error, queue_being_deleted},
                 finish_held_operation(Add)),

    heal(Config, Server3),
    ?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})),
    ?assertEqual({error, not_found},
                 rpc:call(Server1, rabbit_amqqueue, lookup, [QName])),
    ?assertEqual(undefined, rpc:call(Server3, ra_directory, uid_of,
                                     [quorum_queues, RaName])),
    ok.

delete_during_remove_member(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, quorum_queue_deleting_state) of
        true ->
            delete_during_remove_member_(Config);
        false ->
            {skip, "requires the quorum_queue_deleting_state feature flag"}
    end.

delete_during_remove_member_(Config) ->
    [Server1 | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    RaName = ra_name(QQ),
    Props = #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>},
                             <<"x-quorum-initial-group-size">> => {ulong, 4}}},
    {_, _, LinkPair1} = Init1 = init(Server1, Config),
    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair1, QQ, Props)),
    ok = close(Init1),
    [{leader, Leader}, {online, Members}] =
        ?awaitMatch([{leader, _}, {online, [_, _, _, _]}],
                    rpc:call(Server1, rabbit_quorum_queue, infos,
                             [QName, [leader, online]]),
                    ?DEFAULT_AWAIT),
    ?awaitMatch({ok, #{cluster_change_permitted := true}, _},
                rpc:call(Leader, ra, member_overview, [{RaName, Leader}]),
                ?DEFAULT_AWAIT),
    [Removed, Remover | Partitioned] = Members,

    Remove = start_held_member_change(
               Config, Remover,
               fun() ->
                       rabbit_quorum_queue:delete_member(<<"/">>, QQ, Removed)
               end),
    IsRemovedOn = fun(Node) ->
                          case rpc:call(Node, ra, members,
                                        [{local, {RaName, Node}}]) of
                              {ok, Ms, _} ->
                                  not lists:member({RaName, Removed}, Ms);
                              _ ->
                                  false
                          end
                  end,
    [?awaitMatch(true, IsRemovedOn(Node), ?DEFAULT_AWAIT) || Node <- Partitioned],

    partition(Config, Partitioned),
    {_, _, LinkPair} = Init = init(Remover, Config),
    ?assertMatch({ok, _}, rabbitmq_amqp_client:delete_queue(LinkPair, QQ)),
    ?assertMatch({error, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair, QQ, Props)),

    heal(Config, Partitioned),
    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair, QQ, Props)),
    ?awaitMatch(ok, rpc:call(Remover, rabbit_quorum_queue, add_member,
                             [<<"/">>, QQ, Removed, voter, 30000]),
                ?DEFAULT_AWAIT),
    UId = rpc:call(Removed, ra_directory, uid_of, [quorum_queues, RaName]),
    ?assert(is_binary(UId)),
    _ = finish_held_operation(Remove),
    ?assertEqual(UId,
                 rpc:call(Removed, ra_directory, uid_of, [quorum_queues, RaName])),
    {ok, Redeclared} = rpc:call(Remover, rabbit_amqqueue, lookup, [QName]),
    ?assertMatch(#{nodes := #{Removed := UId}},
                 amqqueue:get_type_state(Redeclared)),

    ?assertMatch({ok, _}, rabbitmq_amqp_client:delete_queue(LinkPair, QQ)),
    ok = close(Init),
    ?assertEqual([], [Node || Node <- Servers,
                              rpc:call(Node, ra_directory, uid_of,
                                       [quorum_queues, RaName]) =/= undefined]).

start_held_member_change(Config, Node, Change) ->
    Self = self(),
    ShouldHold = fun() ->
                         case get(hold_try_update) of
                             0 ->
                                 put(hold_try_update, done),
                                 true;
                             N when is_integer(N) ->
                                 put(hold_try_update, N - 1),
                                 false;
                             _ ->
                                 false
                         end
                 end,
    ok = hold_try_update(Config, Node, ShouldHold),
    _ = rpc:call(Node, erlang, spawn,
                 [fun() ->
                          put(hold_try_update, 1),
                          Self ! {held_operation, Change()}
                  end]),
    await_held_operation(Node).

start_held_queue_delete(Config, Node, QQ) ->
    Self = self(),
    ok = hold_try_update(Config, Node, fun() -> true end),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Node),
    spawn(fun() ->
                  Self ! {held_operation,
                          amqp_channel:call(Ch, #'queue.delete'{queue = QQ})}
          end),
    await_held_operation(Node).

hold_try_update(Config, Node, ShouldHold) ->
    Self = self(),
    ok = rabbit_ct_broker_helpers:setup_meck(Config, [?MODULE]),
    ok = rpc:call(Node, meck, new, [rabbit_db_queue, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect,
                  [rabbit_db_queue, try_update,
                   fun(Name, Fun, Options) ->
                           case ShouldHold() of
                               true ->
                                   Self ! {try_update, self()},
                                   receive continue -> ok end;
                               false ->
                                   ok
                           end,
                           meck:passthrough([Name, Fun, Options])
                   end]).

await_held_operation(Node) ->
    Fail = fun(Reason) ->
                   ok = rpc:call(Node, meck, unload, [rabbit_db_queue]),
                   ct:fail(Reason)
           end,
    receive {try_update, Pid} -> {Node, Pid};
            {held_operation, Early} -> Fail({held_operation, Early})
    after 30000 -> Fail(no_try_update)
    end.

finish_held_operation({Node, Held}) ->
    Held ! continue,
    try
        receive {held_operation, Res} -> Res
        after 60000 -> ct:fail(no_held_operation)
        end
    after
        ok = rpc:call(Node, meck, unload, [rabbit_db_queue])
    end.

redeclare_small_group_partitioned_size_1(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, quorum_queue_deleting_state) of
        true ->
            redeclare_small_group_partitioned_size_1_(Config);
        false ->
            {skip, "requires the quorum_queue_deleting_state feature flag"}
    end.

redeclare_small_group_partitioned_size_1_(Config) ->
    [Server1, _, Server3] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Props = #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>},
                             <<"x-quorum-initial-group-size">> => {ulong, 1}}},
    {_, _, LinkPair1} = Init1 = init(Server1, Config),
    {_, _, LinkPair3} = Init3 = init(Server3, Config),

    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair3, QQ, Props)),
    ok = close(Init3),
    ?awaitMatch([{online, [Server3]}],
                rpc:call(Server1, rabbit_quorum_queue, infos, [QName, [online]]),
                ?DEFAULT_AWAIT),

    partition(Config, Server3),
    ?assertMatch({ok, _}, rabbitmq_amqp_client:delete_queue(LinkPair1, QQ)),
    ?assertMatch({error, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair1, QQ, Props)),

    heal(Config, Server3),
    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair1, QQ, Props)),
    ok = close(Init1).

redeclare_small_group_partitioned_size_3(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, quorum_queue_deleting_state) of
        true ->
            redeclare_small_group_partitioned_size_3_(Config);
        false ->
            {skip, "requires the quorum_queue_deleting_state feature flag"}
    end.

redeclare_small_group_partitioned_size_3_(Config) ->
    [Server1, _, _, _, Server5] =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Props = #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>},
                             <<"x-quorum-initial-group-size">> => {ulong, 3}}},
    {_, _, LinkPair1} = Init1 = init(Server1, Config),
    {_, _, LinkPair5} = Init5 = init(Server5, Config),

    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair5, QQ, Props)),
    ok = close(Init5),
    [{leader, Server5}, {online, Online}] =
        ?awaitMatch([{leader, Server5}, {online, [_, _, _]}],
                    rpc:call(Server5, rabbit_quorum_queue, infos,
                             [QName, [leader, online]]),
                    ?DEFAULT_AWAIT),

    %% partition as S1 * * | S5 *, with the leader on S5
    [Follower | _] = Online -- [Server1, Server5],
    Minority = [Server5, Follower],
    partition(Config, Minority),

    %% delete and redeclare on the majority side
    ?assertMatch({ok, _}, rabbitmq_amqp_client:delete_queue(LinkPair1, QQ)),
    ?assertMatch({error, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair1, QQ, Props)),

    heal(Config, Minority),
    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair1, QQ, Props)),
    ok = close(Init1).

redeclare_after_committed_partial_delete(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, quorum_queue_deleting_state) of
        true ->
            redeclare_after_committed_partial_delete_(Config);
        false ->
            {skip, "requires the quorum_queue_deleting_state feature flag"}
    end.

redeclare_after_committed_partial_delete_(Config) ->
    [_, _, Server3, _, _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    QQ = ?config(queue_name, Config),
    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    Props = #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>},
                             <<"x-quorum-initial-group-size">> => {ulong, 3}}},
    {_, _, LinkPair3} = Init3 = init(Server3, Config),
    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair3, QQ, Props)),
    ok = close(Init3),
    [{leader, Server3}, {online, Online}] =
        ?awaitMatch([{leader, Server3}, {online, [_, _, _]}],
                    rpc:call(Server3, rabbit_quorum_queue, infos,
                             [QName, [leader, online]]),
                    ?DEFAULT_AWAIT),
    Followers = Online -- [Server3],
    [NonMember | _] = Servers -- Online,

    %% pick leader and block traffic such that the Raft command goes around,
    %% but the deleter fails to force delete 2
    Khepri = {rpc:call(Server3, rabbit_khepri, get_ra_cluster_name, []), Server3},
    _ = rpc:call(Server3, ra, transfer_leadership, [Khepri, Khepri]),
    ?awaitMatch({ok, _, Khepri}, rpc:call(Server3, ra, members, [Khepri]),
                ?DEFAULT_AWAIT),

    block_between([NonMember], Followers),
    {_, _, LinkPair} = Init = init(NonMember, Config),
    ?assertMatch({ok, _}, rabbitmq_amqp_client:delete_queue(LinkPair, QQ)),
    {ok, Deleting} = rpc:call(NonMember, rabbit_amqqueue, lookup, [QName]),
    ?assertEqual(deleting, amqqueue:get_state(Deleting)),
    ?assertMatch({ok, _},
                 rabbitmq_amqp_client:declare_queue(LinkPair, QQ, Props)),
    ok = close(Init),

    allow_between([NonMember], Followers),
    ok.

num_ready_messages(ServerId) ->
    case ra:member_overview(ServerId) of
        {ok, #{machine := #{num_ready_messages := N}}, _} -> N;
        _ -> undefined
    end.

partition(Config, Node) when is_atom(Node) ->
    partition(Config, [Node]);
partition(Config, Nodes) ->
    block_between(
      Nodes, rabbit_ct_broker_helpers:get_node_configs(Config, nodename) -- Nodes).

block_between(Nodes, Others) ->
    [rabbit_ct_broker_helpers:block_traffic_between(Node, N)
     || Node <- Nodes, N <- Others],
    [rabbit_ct_helpers:await_condition(
       fun() -> not lists:member(Node, erpc:call(N, erlang, nodes, [])) end,
       30000) || Node <- Nodes, N <- Others],
    ok.

heal(Config, Node) when is_atom(Node) ->
    heal(Config, [Node]);
heal(Config, Nodes) ->
    allow_between(
      Nodes, rabbit_ct_broker_helpers:get_node_configs(Config, nodename) -- Nodes).

allow_between(Nodes, Others) ->
    [rabbit_ct_broker_helpers:allow_traffic_between(Node, N)
     || Node <- Nodes, N <- Others],
    [rabbit_ct_helpers:await_condition(
       fun() ->
               _ = erpc:call(N, net_adm, ping, [Node]),
               lists:member(Node, erpc:call(N, erlang, nodes, []))
       end, 30000) || Node <- Nodes, N <- Others],
    ok.

reconnect_consumer_and_publish(Config) ->
    [Server | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    {ok, _, {_, Leader}} = ra:members({RaName, Server}),
    [F1, F2] = lists:delete(Leader, Servers),
    ChF = rabbit_ct_client_helpers:open_channel(Config, F1),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    subscribe(ChF, QQ, false),
    receive
        {#'basic.deliver'{redelivered = false}, _} ->
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 1)
    end,
    Up = [Leader, F2],
    rabbit_ct_broker_helpers:block_traffic_between(F1, Leader),
    rabbit_ct_broker_helpers:block_traffic_between(F1, F2),

    wait_for_messages_ready(Up, RaName, 1),
    wait_for_messages_pending_ack(Up, RaName, 0),
    wait_for_messages_ready([F1], RaName, 0),
    wait_for_messages_pending_ack([F1], RaName, 1),
    rabbit_ct_broker_helpers:allow_traffic_between(F1, Leader),
    rabbit_ct_broker_helpers:allow_traffic_between(F1, F2),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 2),
    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag,
                          redelivered = false}, _} ->
            amqp_channel:cast(ChF, #'basic.ack'{delivery_tag = DeliveryTag,
                                                multiple     = false}),
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 1)
    end,
    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag2,
                          redelivered = true}, _} ->
            amqp_channel:cast(ChF, #'basic.ack'{delivery_tag = DeliveryTag2,
                                                multiple     = false}),
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 0)
    end.

reconnect_consumer_and_wait(Config) ->
    [Server | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    {ok, _, {_, Leader}} = ra:members({RaName, Server}),
    [F1, F2] = lists:delete(Leader, Servers),
    ChF = rabbit_ct_client_helpers:open_channel(Config, F1),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    subscribe(ChF, QQ, false),
    receive
        {#'basic.deliver'{redelivered  = false}, _} ->
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 1)
    end,
    Up = [Leader, F2],
    rabbit_ct_broker_helpers:block_traffic_between(F1, Leader),
    rabbit_ct_broker_helpers:block_traffic_between(F1, F2),
    wait_for_messages_ready(Up, RaName, 1),
    wait_for_messages_pending_ack(Up, RaName, 0),
    wait_for_messages_ready([F1], RaName, 0),
    wait_for_messages_pending_ack([F1], RaName, 1),
    rabbit_ct_broker_helpers:allow_traffic_between(F1, Leader),
    rabbit_ct_broker_helpers:allow_traffic_between(F1, F2),
    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 1),
    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag,
                          redelivered = true}, _} ->
            amqp_channel:cast(ChF, #'basic.ack'{delivery_tag = DeliveryTag,
                                                multiple     = false}),
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 0)
    end.

reconnect_consumer_and_wait_channel_down(Config) ->
    [Server | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    {ok, _, {_, Leader}} = ra:members({RaName, Server}),
    [F1, F2] = lists:delete(Leader, Servers),
    ChF = rabbit_ct_client_helpers:open_channel(Config, F1),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    subscribe(ChF, QQ, false),
    receive
        {#'basic.deliver'{redelivered  = false}, _} ->
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 1)
    after 30000 ->
            flush(1),
            exit(basic_deliver_timeout)
    end,
    Up = [Leader, F2],
    rabbit_ct_broker_helpers:block_traffic_between(F1, Leader),
    rabbit_ct_broker_helpers:block_traffic_between(F1, F2),
    wait_for_messages_ready(Up, RaName, 1),
    wait_for_messages_pending_ack(Up, RaName, 0),
    wait_for_messages_ready([F1], RaName, 0),
    wait_for_messages_pending_ack([F1], RaName, 1),
    rabbit_ct_client_helpers:close_channel(ChF),
    rabbit_ct_broker_helpers:allow_traffic_between(F1, Leader),
    rabbit_ct_broker_helpers:allow_traffic_between(F1, F2),
    %% Let's give it a few seconds to ensure it doesn't attempt to
    %% deliver to the down channel - it shouldn't be monitored
    %% at this time!
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0).

delete_immediately_by_resource(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    %% The stream coordinator is also a ra process, we need to ensure the quorum tests
    %% are not affected by any other ra cluster that could be added in the future
    Children = length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),

    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    Cmd2 = ["eval", "rabbit_amqqueue:delete_immediately_by_resource([rabbit_misc:r(<<\"/\">>, queue, <<\"" ++ binary_to_list(QQ) ++ "\">>)])."],
    ?assertEqual({ok, "ok\n"}, rabbit_ct_broker_helpers:rabbitmqctl(Config, 0, Cmd2)),

    %% Check that the application and process are down
    ?awaitMatch(Children,
                length(rpc:call(Server, supervisor, which_children, [?SUPNAME])),
                60000),
    ?awaitMatch({ra, _, _}, lists:keyfind(ra, 1,
                                          rpc:call(Server, application, which_applications, [])),
                                          ?DEFAULT_AWAIT).

subscribe_redelivery_count(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ,
                         [
                          {<<"x-queue-type">>, longstr, <<"quorum">>},
                          {<<"x-max-in-memory-length">>, long, 0}
                         ])),

    RaName = ra_name(QQ),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    subscribe(Ch, QQ, false),

    DCHeader = <<"x-delivery-count">>,
    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag,
                          redelivered  = false},
         #amqp_msg{props = #'P_basic'{headers = H0}}} ->
            ?assertMatch(undefined, rabbit_basic:header(DCHeader, H0)),
            amqp_channel:cast(Ch, #'basic.reject'{delivery_tag = DeliveryTag,
                                                  requeue = true})
    after ?TIMEOUT ->
              exit(basic_deliver_timeout)
    end,

    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag1,
                          redelivered  = true},
         #amqp_msg{props = #'P_basic'{headers = H1}}} ->
            ?assertMatch({DCHeader, _, 1}, rabbit_basic:header(DCHeader, H1)),
            amqp_channel:cast(Ch, #'basic.reject'{delivery_tag = DeliveryTag1,
                                                  requeue = true})
    after ?TIMEOUT ->
              flush(1),
              exit(basic_deliver_timeout_2)
    end,

    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag2,
                          redelivered  = true},
         #amqp_msg{props = #'P_basic'{headers = H2}}} ->
            ?assertMatch({DCHeader, _, 2}, rabbit_basic:header(DCHeader, H2)),
            amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag2,
                                               multiple = false}),
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 0)
    after ?TIMEOUT ->
              flush(500),
              exit(basic_deliver_timeout_3)
    end.

simulate_consumer_crash(Self, QQ, Config, Server) ->
    Conn = rabbit_ct_client_helpers:open_unmanaged_connection(Config, Server),
    {ok, Chan} = amqp_connection:open_channel(Conn),
    qos(Chan, 2, false),
    subscribe(Chan, QQ, false),
    receive
        {_, _} = All ->
            %% need to do this to trigger the right channel
            %% conditions
            amqp_channel:close(Chan, 541, <<"oh no">>),
            Self ! All
    after 1000 ->
              exit(timeout)
    end.

subscribe_redelivery_limit(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, 1}])),

    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),

    Self = self(),
    FailedMsgFun = fun () -> simulate_consumer_crash(Self, QQ, Config, Server) end,

    _ = spawn_monitor(FailedMsgFun),

    DCHeader = <<"x-delivery-count">>,
    receive
        {#'basic.deliver'{redelivered  = false},
         #amqp_msg{props = #'P_basic'{headers = H0}}} ->
            ?assertMatch(undefined, rabbit_basic:header(DCHeader, H0))
    after 5000 ->
              flush(1),
              ct:fail(no_delivery)
    end,

    %% one more consumer failure should cause the message to be dropped
    _ = spawn_monitor(FailedMsgFun),

    receive
        {#'basic.deliver'{redelivered  = true},
         #amqp_msg{props = #'P_basic'{headers = H1}}} ->
            ?assertMatch({DCHeader, _, 1}, rabbit_basic:header(DCHeader, H1))
    after 5000 ->
              flush(1),
              ct:fail(no_delivery)
    end,
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok.

subscribe_redelivery_limit_disable(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, -1}])),
    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    Self = self(),
    FailedMsgFun = fun () -> simulate_consumer_crash(Self, QQ, Config, Server) end,

    _ = spawn_monitor(FailedMsgFun),

    DCHeader = <<"x-delivery-count">>,
    receive
        {#'basic.deliver'{redelivered  = false},
         #amqp_msg{props = #'P_basic'{headers = H0}}} ->
            ?assertMatch(undefined, rabbit_basic:header(DCHeader, H0))
    after 5000 ->
              flush(1),
              ct:fail(no_delivery)
    end,

    _ = spawn_monitor(FailedMsgFun),
    receive
        {#'basic.deliver'{redelivered = true},
         #amqp_msg{props = #'P_basic'{}}} ->
            ok
    after ?TIMEOUT ->
              flush(1),
              ct:fail("message did not arrive as expected")
    end,
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    ok.

%% Test that consumer credit is increased correctly.
subscribe_redelivery_limit_many(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, 1}])),

    SomePid = spawn(fun() -> ok end),
    FailedMsgFun = fun () -> simulate_consumer_crash(SomePid, QQ, Config, Server) end,

    publish_many(Ch, QQ, 5),
    wait_for_messages(Config, [[QQ, <<"5">>, <<"5">>, <<"0">>]]),

    spawn(FailedMsgFun),
    wait_for_messages(Config, [[QQ, <<"5">>, <<"5">>, <<"0">>]]),

    spawn(FailedMsgFun),
    wait_for_messages(Config, [[QQ, <<"3">>, <<"3">>, <<"0">>]]),

    spawn_and_wait(FailedMsgFun),
    spawn_and_wait(FailedMsgFun),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),

    spawn_and_wait(FailedMsgFun),
    spawn_and_wait(FailedMsgFun),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok.

spawn_and_wait(Fun) ->
    {_, Ref} = spawn_monitor(Fun),
    receive
        {'DOWN', Ref, _, _, _} ->
            ok
    after 5000 ->
              flush(1),
              ct:fail(spawn_and_wait_timout)
    end.


subscribe_redelivery_policy(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"delivery-limit">>, <<".*">>, <<"queues">>,
           [{<<"delivery-limit">>, 1}]),

    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    Self = self(),
    FailedMsgFun = fun () -> simulate_consumer_crash(Self, QQ, Config, Server) end,

    DCHeader = <<"x-delivery-count">>,
    spawn(FailedMsgFun),
    receive
        {#'basic.deliver'{redelivered  = false},
         #amqp_msg{props = #'P_basic'{headers = H0}}} ->
            ?assertMatch(undefined, rabbit_basic:header(DCHeader, H0))
    after 5000 ->
              flush(1),
              ct:fail(timeout)
    end,

    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    spawn(FailedMsgFun),
    receive
        {#'basic.deliver'{redelivered  = true},
         #amqp_msg{props = #'P_basic'{headers = H1}}} ->
            ?assertMatch({DCHeader, _, 1}, rabbit_basic:header(DCHeader, H1))
    after 5000 ->
              flush(1),
              ct:fail(timeout)
    end,

    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"delivery-limit">>).

delivery_limit_policy_update(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),

    %% Declare quorum queue without delivery limit
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    VHost = <<"%2F">>,
    RaName = binary_to_atom(<<VHost/binary, "_", QQ/binary>>, utf8),

    %% Initially, delivery_limit should be the default (20)
    ?awaitMatch({ok, #{machine := #{config := #{delivery_limit := 20}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),

    %% Set a delivery limit policy
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"delivery-limit-test">>, <<".*">>, <<"queues">>,
           [{<<"delivery-limit">>, 5}]),

    %% Verify that the policy was applied to the queue config
    ?awaitMatch({ok, #{machine := #{config := #{delivery_limit := 5}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),

    %% Update the policy with a new delivery limit
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"delivery-limit-test">>, <<".*">>, <<"queues">>,
           [{<<"delivery-limit">>, 10}]),

    %% Verify that the new policy was applied
    ?awaitMatch({ok, #{machine := #{config := #{delivery_limit := 10}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),

    %% Clear the policy
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"delivery-limit-test">>),

    %% Verify that the default delivery limit is restored
    ?awaitMatch({ok, #{machine := #{config := #{delivery_limit := 20}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT).

subscribe_redelivery_limit_with_dead_letter(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    DLX = <<"subcribe_redelivery_limit_with_dead_letter_dlx">>,
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, 1},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, DLX}
                                 ])),
    ?assertEqual({'queue.declare_ok', DLX, 0, 0},
                 declare(Ch, DLX, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),

    DCHeader = <<"x-delivery-count">>,
    Self = self(),
    FailedMsgFun = fun () -> simulate_consumer_crash(Self, QQ, Config, Server) end,
    spawn(FailedMsgFun),
    receive
        {#'basic.deliver'{redelivered  = false},
         #amqp_msg{props = #'P_basic'{headers = H0}}} ->
            ?assertMatch(undefined, rabbit_basic:header(DCHeader, H0))
    after 5000 ->
              flush(1),
              ct:fail(timeout)
    end,

    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    spawn(FailedMsgFun),
    receive
        {#'basic.deliver'{redelivered  = true},
         #amqp_msg{props = #'P_basic'{headers = H1}}} ->
            ?assertMatch({DCHeader, _, 1}, rabbit_basic:header(DCHeader, H1))
    after 5000 ->
              flush(1),
              ct:fail(timeout)
    end,

    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    wait_for_messages(Config, [[DLX, <<"1">>, <<"1">>, <<"0">>]]).

acquired_limit_nack(Config) ->
    check_quorum_queues_v10_compat(Config),
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    DLX = <<"acquired_limit_nack_dlx">>,
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, -1},
                                  {<<"x-acquired-limit">>, long, 1},
                                  {<<"x-dead-letter-exchange">>, longstr, <<>>},
                                  {<<"x-dead-letter-routing-key">>, longstr, DLX}
                                 ])),
    ?assertEqual({'queue.declare_ok', DLX, 0, 0},
                 declare(Ch, DLX, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    {#'basic.get_ok'{delivery_tag = DTag1,
                     redelivered = false}, _} = basic_get(Ch, QQ, false, 300),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DTag1,
                                        requeue = true}),
    {#'basic.get_ok'{delivery_tag = DTag2,
                     redelivered = true}, _} = basic_get(Ch, QQ, false, 300),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DTag2,
                                        requeue = true}),

    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    wait_for_messages(Config, [[DLX, <<"1">>, <<"1">>, <<"0">>]]),
    {#'basic.get_ok'{}, #amqp_msg{props = #'P_basic'{headers = H}}} =
        basic_get(Ch, DLX, true, 300),
    ?assertEqual({<<"x-first-death-reason">>, longstr, <<"delivery_limit">>},
                 rabbit_basic:header(<<"x-first-death-reason">>, H)).

acquired_limit_policy(Config) ->
    check_quorum_queues_v10_compat(Config),
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-acquired-limit">>, long, 5}])),
    RaName = ra_name(QQ),
    ?awaitMatch({ok, #{machine := #{config := #{acquired_limit := 5}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),

    PolicyName = <<"acquired-limit-test">>,
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, PolicyName, QQ, <<"queues">>,
           [{<<"acquired-limit">>, 2}]),
    ?awaitMatch({ok, #{machine := #{config := #{acquired_limit := 2}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),

    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, PolicyName, QQ, <<"queues">>,
           [{<<"acquired-limit">>, 10}]),
    ?awaitMatch({ok, #{machine := #{config := #{acquired_limit := 5}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),

    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, PolicyName, QQ, <<"queues">>,
           [{<<"acquired-limit">>, 1}]),
    ?awaitMatch({ok, #{machine := #{config := #{acquired_limit := 1}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),

    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, PolicyName),
    ?awaitMatch({ok, #{machine := #{config := #{acquired_limit := 5}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT).

consume_redelivery_count(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    publish(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),

    DCHeader = <<"x-delivery-count">>,

    {#'basic.get_ok'{delivery_tag = DeliveryTag,
                     redelivered = false},
     #amqp_msg{props = #'P_basic'{headers = H0}}} =
        amqp_channel:call(Ch, #'basic.get'{queue = QQ,
                                           no_ack = false}),
    ?assertMatch(undefined, rabbit_basic:header(DCHeader, H0)),
    amqp_channel:cast(Ch, #'basic.reject'{delivery_tag = DeliveryTag,
                                          requeue = true}),
    %% wait for requeuing
    {#'basic.get_ok'{delivery_tag = DeliveryTag1,
                     redelivered = true},
     #amqp_msg{props = #'P_basic'{headers = H1}}} =
        basic_get(Ch, QQ, false, 300),

    ?assertMatch({DCHeader, _, 1}, rabbit_basic:header(DCHeader, H1)),
    amqp_channel:cast(Ch, #'basic.reject'{delivery_tag = DeliveryTag1,
                                          requeue = true}),

    {#'basic.get_ok'{delivery_tag = DeliveryTag2,
                     redelivered = true},
     #amqp_msg{props = #'P_basic'{headers = H2}}} =
        amqp_channel:call(Ch, #'basic.get'{queue = QQ,
                                           no_ack = false}),
    ?assertMatch({DCHeader, _, 2}, rabbit_basic:header(DCHeader, H2)),
    amqp_channel:cast(Ch, #'basic.reject'{delivery_tag = DeliveryTag2,
                                          requeue = true}),
    ok.

message_bytes_metrics(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    {ok, _, {_, Leader}} = ra:members({RaName, Server}),
    QRes = rabbit_misc:r(<<"/">>, queue, QQ),

    publish(Ch, QQ),

    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    rabbit_ct_helpers:await_condition(
      fun() ->
              {M, M, 0} = get_message_bytes(Leader, QRes),
              M > 0
      end, 30000),

    {MsgSize, _, _} = get_message_bytes(Leader, QRes),
    subscribe(Ch, QQ, false),

    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 1),
    rabbit_ct_helpers:await_condition(
      fun() ->
              {MsgSize, 0, MsgSize} == get_message_bytes(Leader, QRes)
      end, 30000),

    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag,
                          redelivered  = false}, _} ->
            amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag,
                                                multiple = false,
                                                requeue = false}),
            wait_for_messages_ready(Servers, RaName, 0),
            wait_for_messages_pending_ack(Servers, RaName, 0),
            rabbit_ct_helpers:await_condition(
              fun() ->
                      {0, 0, 0} == get_message_bytes(Leader, QRes)
              end, 30000)
    end,

    %% Let's publish and then close the consumer channel. Messages must be
    %% returned to the queue
    publish(Ch, QQ),

    wait_for_messages_ready(Servers, RaName, 0),
    wait_for_messages_pending_ack(Servers, RaName, 1),
    rabbit_ct_helpers:await_condition(
      fun() ->
              {MsgSize, 0, MsgSize} == get_message_bytes(Leader, QRes)
      end, 30000),

    rabbit_ct_client_helpers:close_channel(Ch),

    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    rabbit_ct_helpers:await_condition(
      fun() ->
              {MsgSize, MsgSize, 0} == get_message_bytes(Leader, QRes)
      end, 30000),
    ok.

memory_alarm_rolls_wal(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    #{wal_data_dir := WalDataDir} = ra_system:fetch(quorum_queues, Server),
    [Wal0] = filelib:wildcard(WalDataDir ++ "/*.wal"),
    rabbit_ct_broker_helpers:set_alarm(Config, Server, memory),
    rabbit_ct_helpers:await_condition(
      fun() -> rabbit_ct_broker_helpers:get_alarms(Config, Server) =/= [] end,
      30000
     ),
    rabbit_ct_helpers:await_condition(
      fun() ->
              List = filelib:wildcard(WalDataDir ++ "/*.wal"),
              %% There is a small time window where there could be no
              %% file, but we need to wait for it to ensure it is not
              %% roll over again later on
              [Wal0] =/= List andalso [] =/= List
      end, 30000),
    Wal1 = lists:last(lists:sort(filelib:wildcard(WalDataDir ++ "/*.wal"))),

    %% roll over shouldn't happen if we trigger a new alarm in less than
    %% min_wal_roll_over_interval
    rabbit_ct_broker_helpers:set_alarm(Config, Server, memory),
    rabbit_ct_helpers:await_condition(
      fun() -> rabbit_ct_broker_helpers:get_alarms(Config, Server) =/= [] end,
      30000
     ),
    timer:sleep(1000),
    Wal2 = lists:last(lists:sort(filelib:wildcard(WalDataDir ++ "/*.wal"))),
    ?assert(Wal1 == Wal2),
    lists:foreach(fun (Node) ->
        ok = rabbit_ct_broker_helpers:clear_alarm(Config, Node, memory)
    end, rabbit_ct_broker_helpers:get_node_configs(Config, nodename)),
    ?awaitMatch([], rabbit_ct_broker_helpers:get_alarms(Config, Server), ?DEFAULT_AWAIT),
    ok.

reclaim_memory_with_wrong_queue_type(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    CQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0}, declare(Ch, CQ, [])),
    %% legacy, special case for classic queues
    ?assertMatch({error, classic_queue_not_supported},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              reclaim_memory, [<<"/">>, CQ])),
    SQ = ?config(alt_queue_name, Config),
    ?assertEqual({'queue.declare_ok', SQ, 0, 0},
                 declare(Ch, SQ, [{<<"x-queue-type">>, longstr, <<"stream">>}])),
    %% all other (future) queue types get the same error
    ?assertMatch({error, not_quorum_queue},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              reclaim_memory, [<<"/">>, SQ])),
    ok.

queue_length_limit_drop_head(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-max-length">>, long, 1}])),

    RaName = ra_name(QQ),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{props   = #'P_basic'{delivery_mode = 2},
                                     payload = <<"msg1">>}),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{props   = #'P_basic'{delivery_mode = 2},
                                     payload = <<"msg2">>}),
    wait_for_consensus(QQ, Config),
    wait_for_messages_ready(Servers, RaName, 1),
    wait_for_messages_pending_ack(Servers, RaName, 0),
    wait_for_messages_total(Servers, RaName, 1),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"msg2">>}},
                 amqp_channel:call(Ch, #'basic.get'{queue = QQ,
                                                    no_ack = true})).

queue_length_limit_reject_publish(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-max-length">>, long, 1},
                                  {<<"x-overflow">>, longstr, <<"reject-publish">>}])),

    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    ok = publish_confirm(Ch, QQ),
    ok = publish_confirm(Ch, QQ),
    %% give the channel some time to process the async reject_publish notification
    %% now that we are over the limit it should start failing
    wait_for_messages_total(Servers, RaName, 2),
    fail = publish_confirm(Ch, QQ),
    %% remove all messages
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = _}},
                 amqp_channel:call(Ch, #'basic.get'{queue = QQ,
                                                    no_ack = true})),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = _}},
                 amqp_channel:call(Ch, #'basic.get'{queue = QQ,
                                                    no_ack = true})),
    %% publish should be allowed again now
    ok = publish_confirm(Ch, QQ),
    ok.

queue_length_limit_policy_cleared(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"max-length">>, QQ, <<"queues">>,
           [{<<"max-length">>, 2},
            {<<"overflow">>, <<"reject-publish">>}]),
    RaName = ra_name(QQ),
    % QueryFun = fun rabbit_fifo:overview/1,
    ?awaitMatch({ok, #{machine := #{config := #{max_length := 2}}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    ok = publish_confirm(Ch, QQ),
    ok = publish_confirm(Ch, QQ),
    ok = publish_confirm(Ch, QQ), %% QQs allow one message above the limit
    wait_for_messages_ready(Servers, RaName, 3),
    fail = publish_confirm(Ch, QQ),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"max-length">>),
    ?awaitMatch({ok, #{machine := #{config := #{max_length := undefined}}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    ok = publish_confirm(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 4).

queue_length_limit_policy_reject_publish_to_drop_head(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"max-length">>, QQ, <<"queues">>,
           [{<<"max-length">>, 2},
            {<<"overflow">>, <<"reject-publish">>}]),
    RaName = ra_name(QQ),
    ?awaitMatch({ok, #{machine := #{config := #{max_length := 2}}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    publish_confirm_many(Ch, QQ, 3), %% QQs allow one message above the limit
    wait_for_messages_ready(Servers, RaName, 3),
    fail = publish_confirm(Ch, QQ),
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"max-length">>, QQ, <<"queues">>,
           [{<<"max-length">>, 2},
            {<<"overflow">>, <<"drop-head">>}]),
    ?awaitMatch({ok, #{machine := #{config := #{overflow_strategy := drop_head}}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    ok = publish_confirm(Ch, QQ),
    wait_for_messages_ready(Servers, RaName, 2),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"max-length">>).

purge(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    RaName = ra_name(QQ),
    Msg1 = <<"msg1">>,
    Msg2 = <<"msg11">>,

    publish(Ch, QQ, Msg1),
    publish(Ch, QQ, Msg2),
    wait_for_messages(Config, [[QQ, <<"2">>, <<"2">>, <<"0">>]]),

    {'queue.purge_ok', 2} = amqp_channel:call(Ch, #'queue.purge'{queue = QQ}),

    ?assertMatch(#{num_messages := 0},  machine_overview({RaName, Server})),
    ok.

peek(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-max-in-memory-length">>, long, 2}])),

    Msg1 = <<"msg1">>,
    Msg2 = <<"msg11">>,

    QName = rabbit_misc:r(<<"/">>, queue, QQ),
    ?assertMatch({error, no_message_at_pos},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              peek, [1, QName])),
    publish(Ch, QQ, Msg1),
    publish(Ch, QQ, Msg2),
    wait_for_messages(Config, [[QQ, <<"2">>, <<"2">>, <<"0">>]]),

    ?assertMatch({ok, [_|_]},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              peek, [1, QName])),
    ?assertMatch({ok, [_|_]},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              peek, [2, QName])),
    ?assertMatch({error, no_message_at_pos},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              peek, [3, QName])),

    wait_for_messages(Config, [[QQ, <<"2">>, <<"2">>, <<"0">>]]),
    ok.

oldest_entry_timestamp(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-max-in-memory-length">>, long, 2}])),

    Msg1 = <<"msg1">>,
    VHost = <<"%2F">>,
    ServerId = binary_to_atom(<<VHost/binary, "_", QQ/binary>>, utf8),

    ?assertMatch({ok, Ts} when is_integer(Ts),
                 rabbit_ct_broker_helpers:rpc(Config, 0, ra,
                                              aux_command,
                                              [ServerId, oldest_entry_timestamp])),
    publish(Ch, QQ, Msg1),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),

    ?assertMatch({ok, Ts} when is_integer(Ts),
                 rabbit_ct_broker_helpers:rpc(Config, 0, ra,
                                              aux_command,
                                              [ServerId, oldest_entry_timestamp])),
    ?assertMatch({ok, Ts} when is_integer(Ts),
                 rabbit_ct_broker_helpers:rpc(Config, 0, ra,
                                              aux_command,
                                              [ServerId, oldest_entry_timestamp])),

    {'queue.purge_ok', 1} = amqp_channel:call(Ch, #'queue.purge'{queue = QQ}),
    Now = erlang:system_time(millisecond),
    ?awaitMatch({ok, Ts2} when is_integer(Ts2) andalso Ts2 > Now,
                rabbit_ct_broker_helpers:rpc(Config, 0, ra,
                                             aux_command,
                                             [ServerId, oldest_entry_timestamp]),
                5_000),

    ok.

-define(STATUS_MATCH(N, RS, T),
        [{<<"Node Name">>, N},
         {<<"Raft State">>, RS},
         {<<"Membership">>, _},
         {<<"Last Log Index">>, _},
         {<<"Last Written">>, _},
         {<<"Last Applied">>, _},
         {<<"Commit Index">>, _},
         {<<"Snapshot Index">>, _},
         {<<"Term">>, T},
         {<<"Machine Version">>, _}
        ]).

status(Config) ->
    [Server | _] = Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-max-in-memory-length">>, long, 2}])),

    Msg1 = <<"msg1">>,
    Msg2 = <<"msg11">>,

    publish(Ch, QQ, Msg1),
    publish(Ch, QQ, Msg2),
    wait_for_messages(Config, [[QQ, <<"2">>, <<"2">>, <<"0">>]]),

    [N1, N2, N3] = lists:sort(Nodes),

    %% check that nodes are returned and that at least the term isn't
    %% defaulted (i.e. there was an error)
    ?assertMatch([?STATUS_MATCH(N1, _, T1),
                  ?STATUS_MATCH(N2, _, T2),
                  ?STATUS_MATCH(N3, _, T3)
                 ] when T1 /= <<>> andalso
                        T2 /= <<>> andalso
                        T3 /= <<>>,
                        rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_queue_type_ra,
                                                     status, [<<"/">>, QQ])),
    wait_for_messages(Config, [[QQ, <<"2">>, <<"2">>, <<"0">>]]),
    ok.

%% Only meaningful in a mixed-version cluster test. Since the queue's
%% group spans all three nodes, its machine version stays pinned to
%% whatever the oldest member supports, so local queries from the first
%% node must still succeed instead of crashing with function_clause
%% against that older state shape.
mixed_version_local_queries(Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        false ->
            {skip, "mixed_version_local_queries only relevant in mixed version mode"};
        true ->
            mixed_version_local_queries0(Config)
    end.

mixed_version_local_queries0(Config) ->
    [Server0 | _] = Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-quorum-initial-group-size">>, long, 3}])),
    ?awaitMatch({ok, Members, _} when length(Members) == 3,
                ra:members({RaName, Server0}),
                ?DEFAULT_AWAIT),

    publish(Ch, QQ),
    wait_for_messages_ready(Nodes, RaName, 1),

    [begin
         ServerId = {RaName, Node},
         [?assertMatch({ok, _, _},
                       rabbit_ct_broker_helpers:rpc(
                         Config, 0, rabbit_fifo_client, local_query,
                         [ServerId, QueryFun, 5000]))
          || QueryFun <- [query_notify_decorators_info,
                          query_consumers,
                          query_stat]]
     end || Node <- Nodes],
    ok.

status_noproc(Config) ->
    Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    [N1, N2, N3] = lists:sort(Nodes),

    Ch = rabbit_ct_client_helpers:open_channel(Config, N1),

    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ensure_qq_proc_dead(Config, N1, RaName),
    %% simulate that the queue member terminated so early that it
    %% hasn't recorded any counters yet
    rabbit_ct_broker_helpers:rpc(Config, N1, ra_counters, delete, [{RaName, N1}]),

    %% check that some status is returned for each node;
    %% N2 and N3 need time to elect a leader after N1's process is killed
    ?awaitMatch([?STATUS_MATCH(N1, noproc, T1),
                 ?STATUS_MATCH(N2, RS2, T2),
                 ?STATUS_MATCH(N3, RS3, T3)
                ] when T1 == <<>> andalso
                       T2 /= <<>> andalso
                       T3 /= <<>> andalso
                       (RS2 == leader orelse RS2 == follower) andalso
                       (RS3 == leader orelse RS3 == follower),
                rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                             status, [<<"/">>, QQ]),
                30_000),
    ok.
format(Config) ->
    %% tests rabbit_quorum_queue:format/2
    Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Server = case Nodes of
                 [N] ->
                     N;
                 [_, N | _] ->
                     N
             end,

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Q = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    Vhost = ?config(rmq_vhost, Config),
    QName = #resource{virtual_host = Vhost,
                      kind = queue,
                      name = Q},
    {ok, QRecord}  = rabbit_ct_broker_helpers:rpc(Config, Server,
                                                  rabbit_amqqueue,
                                                  lookup, [QName]),
    %% restart the quorum
    Fmt = rabbit_ct_broker_helpers:rpc(Config, Server, rabbit_quorum_queue,
                                       ?FUNCTION_NAME, [QRecord, #{}]),

    %% test all up case
    ?assertMatch(
       T when T =:= <<"quorum">> orelse T =:= quorum,
       proplists:get_value(type, Fmt)),
    ?assertEqual(running, proplists:get_value(state, Fmt)),
    ?assertEqual(Server, proplists:get_value(leader, Fmt)),
    ?assertEqual(Server, proplists:get_value(node, Fmt)),
    ?assertEqual(Nodes, proplists:get_value(online, Fmt)),
    ?assertEqual(Nodes, proplists:get_value(members, Fmt)),

    case length(Nodes) of
        3 ->
            [Server1, _Server2, Server3] = Nodes,
            ok = rabbit_control_helper:command(stop_app, Server1),
            ok = rabbit_control_helper:command(stop_app, Server3),

            Fmt2 = rabbit_ct_broker_helpers:rpc(Config, Server, rabbit_quorum_queue,
                                               ?FUNCTION_NAME, [QRecord, #{}]),
            ok = rabbit_control_helper:command(start_app, Server1),
            ok = rabbit_control_helper:command(start_app, Server3),
            ?assertMatch(
               T when T =:= <<"quorum">> orelse T =:= quorum,
               proplists:get_value(type, Fmt2)),
            ?assertEqual(minority, proplists:get_value(state, Fmt2)),
            ?assertEqual(Server, proplists:get_value(leader, Fmt2)),
            ?assertEqual(Server, proplists:get_value(node, Fmt2)),
            ?assertEqual([Server], proplists:get_value(online, Fmt2)),
            ?assertEqual(Nodes, proplists:get_value(members, Fmt2)),
            ok;
        1 ->
            ok
    end,
    ?assertMatch(#'queue.delete_ok'{},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q})),
    ok.

peek_with_wrong_queue_type(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    CQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', CQ, 0, 0}, declare(Ch, CQ, [])),

    CQName = rabbit_misc:r(<<"/">>, queue, CQ),
    %% legacy, special case for classic queues
    ?assertMatch({error, classic_queue_not_supported},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              peek, [1, CQName])),
    SQ = ?config(alt_queue_name, Config),
    ?assertEqual({'queue.declare_ok', SQ, 0, 0},
                 declare(Ch, SQ, [{<<"x-queue-type">>, longstr, <<"stream">>}])),

    SQName = rabbit_misc:r(<<"/">>, queue, SQ),
    %% all other (future) queue types get the same error
    ?assertMatch({error, not_quorum_queue},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue,
                                              peek, [1, SQName])),
    ok.

message_ttl(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-message-ttl">>, long, 2000}])),

    %% Checking for messages that are short-lived could cause intermitent
    %% failures, as these could have expired before the check takes
    %% place. Thus, we're goig to split this testcase in two:
    %% 1. Check that messages published with ttl reach the queue
    %%    This can be easily achieved by having a consumer already
    %%    subscribed to the queue.
    %% 2. Check that messages published eventually disappear from the
    %%    queue.

    Msg1 = <<"msg1">>,
    Msg2 = <<"msg11">>,

    %% 1. Subscribe, publish and consume two messages
    subscribe(Ch, QQ, false),
    publish(Ch, QQ, Msg1),
    publish(Ch, QQ, Msg2),
    wait_for_messages(Config, [[QQ, <<"2">>, <<"0">>, <<"2">>]]),
    receive_and_ack(Ch),
    receive_and_ack(Ch),
    cancel(Ch),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),

    %% 2. Publish two messages and wait until queue is empty
    publish(Ch, QQ, Msg1),
    publish(Ch, QQ, Msg2),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok.

receive_and_ack(Ch) ->
    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag,
                          redelivered  = false}, _} ->
            amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag,
                                               multiple = false})
    after ?TIMEOUT ->
              flush(1),
              ct:fail("receive_and_ack timed out", [])
    end.

message_ttl_policy(Config) ->
    %% Using ttl is very difficult to guarantee 100% test rate success, unless
    %% using really high ttl values. Previously, this test used 1s and 3s ttl,
    %% but expected to see first the messages in the queue and then the messages
    %% gone. A slow CI run, would fail the first assertion as the messages would
    %% have been dropped when the message count was performed. It happened
    %% from time to time making this test case flaky.

    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    ok = rabbit_ct_broker_helpers:set_policy(Config, 0, <<"msg-ttl">>,
                                             QQ, <<"queues">>,
                                             [{<<"message-ttl">>, 1000}]),
    VHost = <<"%2F">>,
    RaName = binary_to_atom(<<VHost/binary, "_", QQ/binary>>, utf8),

    ?awaitMatch({ok, #{machine := #{config := #{msg_ttl := 1000}}}, _},
                rpc:call(Server, ra, member_overview, [RaName]),
                ?DEFAULT_AWAIT),
    Msg1 = <<"msg1">>,
    Msg2 = <<"msg11">>,

    publish(Ch, QQ, Msg1),
    publish(Ch, QQ, Msg2),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),

    ok = rabbit_ct_broker_helpers:set_policy(Config, 0, <<"msg-ttl">>,
                                             QQ, <<"queues">>,
                                             [{<<"message-ttl">>, 1000}]),
    {ok, Overview2, _} = rpc:call(Server, ra, member_overview, [RaName]),
    ?assertMatch(#{machine := #{config := #{msg_ttl := 1000}}}, Overview2),
    publish(Ch, QQ, Msg1),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok.

per_message_ttl(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    Msg1 = <<"msg1">>,

    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    amqp_channel:register_confirm_handler(Ch, self()),
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{props = #'P_basic'{delivery_mode = 2,
                                                        expiration = <<"1000">>},
                                     payload = Msg1}),
    amqp_channel:wait_for_confirms(Ch, 5),
    %% we know the message got to the queue in 2s it should be gone
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok.

per_message_ttl_mixed_expiry(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    Msg1 = <<"msg1">>,
    Msg2 = <<"msg2">>,

    %% message with no expiration
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{props = #'P_basic'{delivery_mode = 2},
                                     payload = Msg1}),
    %% followed by message with expiration
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = QQ},
                           #amqp_msg{props = #'P_basic'{delivery_mode = 2,
                                                        expiration = <<"100">>},
                                     payload = Msg2}),


    wait_for_messages(Config, [[QQ, <<"2">>, <<"2">>, <<"0">>]]),
    %% twice the expiry interval
    timer:sleep(100 * 2),
    subscribe(Ch, QQ, false),
    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag},
         #amqp_msg{payload = Msg1}} ->
            amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag,
                                               multiple     = false})
    after ?TIMEOUT ->
              flush(10),
              ct:fail("basic deliver timeout")
    end,


    %% the second message should NOT be received as it has expired
    receive
        {#'basic.deliver'{}, #amqp_msg{payload = Msg2}} ->
              flush(10),
              ct:fail("unexpected delivery")
    after 500 ->
              ok
    end,
    ok.

per_message_ttl_expiration_too_high(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    MonitorRef = erlang:monitor(process, Ch),

    ok =  amqp_channel:cast(Ch, #'basic.publish'{},
                            #amqp_msg{props = #'P_basic'{expiration = integer_to_binary(10*365*24*60*60*1000+1)}}),
    receive
        {'DOWN', MonitorRef, process, Ch,
         {shutdown, {server_initiated_close, 406, <<"PRECONDITION_FAILED - invalid expiration", _/binary>>}}} ->
            ok
    after ?TIMEOUT ->
              ct:fail("expected channel error")
    end.

consumer_metrics(Config) ->
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),

    Ch1 = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch1, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    subscribe(Ch1, QQ, false),

    RaName = ra_name(QQ),
    {ok, _, {_, Leader}} = ra:members({RaName, Server}),
    QNameRes = rabbit_misc:r(<<"/">>, queue, QQ),
    ?awaitMatch(1,
                begin
                    case rpc:call(Leader, ets, lookup, [queue_metrics, QNameRes]) of
                        [{_, PropList, _}] ->
                            proplists:get_value(consumers, PropList, undefined);
                        _ ->
                            undefined
                    end
                end,
                30000).

delete_if_empty(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    %% Try to delete the quorum queue
    ?assertExit({{shutdown, {connection_closing, {server_initiated_close, 540, _}}}, _},
                amqp_channel:call(Ch, #'queue.delete'{queue = QQ,
                                                      if_empty = true})).

delete_if_unused(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    %% Try to delete the quorum queue
    ?assertExit({{shutdown, {connection_closing, {server_initiated_close, 540, _}}}, _},
                amqp_channel:call(Ch, #'queue.delete'{queue = QQ,
                                                      if_unused = true})).

queue_ttl(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),

    %% Set policy to 10 seconds.
    PolicyName = <<"my-queue-ttl-policy">>,
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, PolicyName, QQ, <<"queues">>,
           [{<<"expires">>, 10000}]),
    %% Set queue arg to 1 second.
    QArgs = [{<<"x-queue-type">>, longstr, <<"quorum">>},
             {<<"x-expires">>, long, 1000}],
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, QArgs)),
    %% The minimum should take effect.
    ?awaitMatch(
       {'EXIT', {{shutdown, {server_initiated_close, 404, _}}, _}},
       catch amqp_channel:call(Ch, #'queue.declare'{
                                      queue = QQ,
                                      passive = true,
                                      durable = true,
                                      auto_delete = false,
                                      arguments = QArgs}),
       5_000),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, PolicyName).

consumer_priorities(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    qos(Ch, 2, false),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% consumer with default priority
    Tag1 = <<"ctag1">>,
    amqp_channel:subscribe(Ch, #'basic.consume'{queue = QQ,
                                                no_ack = false,
                                                consumer_tag = Tag1},
                           self()),
    receive
        #'basic.consume_ok'{consumer_tag = Tag1} ->
             ok
    end,
    %% consumer with higher priority
    Tag2 = <<"ctag2">>,
    amqp_channel:subscribe(Ch, #'basic.consume'{queue = QQ,
                                                arguments = [{"x-priority", long, 10}],
                                                no_ack = false,
                                                consumer_tag = Tag2},
                           self()),
    receive
        #'basic.consume_ok'{consumer_tag = Tag2} ->
             ok
    end,

    publish(Ch, QQ),
    %% Tag2 should receive the message
    DT1 = receive
              {#'basic.deliver'{delivery_tag = D1,
                                consumer_tag = Tag2}, _} ->
                  D1
          after ?TIMEOUT ->
                    flush(100),
                    ct:fail("basic.deliver timeout")
          end,
    publish(Ch, QQ),
    %% Tag2 should receive the message
    receive
        {#'basic.deliver'{delivery_tag = _,
                          consumer_tag = Tag2}, _} ->
            ok
    after ?TIMEOUT ->
              flush(100),
              ct:fail("basic.deliver timeout")
    end,

    publish(Ch, QQ),
    %% Tag1 should receive the message as Tag2 has maxed qos
    receive
        {#'basic.deliver'{delivery_tag = _,
                          consumer_tag = Tag1}, _} ->
            ok
    after ?TIMEOUT ->
              flush(100),
              ct:fail("basic.deliver timeout")
    end,

    ok = amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DT1,
                                        multiple = false}),
    publish(Ch, QQ),
    %% Tag2 should receive the message
    receive
        {#'basic.deliver'{delivery_tag = _,
                          consumer_tag = Tag2}, _} ->
            ok
    after ?TIMEOUT ->
              flush(100),
              ct:fail("basic.deliver timeout")
    end,

    ok.

cancel_consumer_gh_3729(Config) ->
    %% Test the scenario where a message is published to a quorum queue
    %% but the consumer has been cancelled
    %% https://github.com/rabbitmq/rabbitmq-server/pull/3746
    QQ = ?config(queue_name, Config),

    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    ExpectedDeclareRslt0 = #'queue.declare_ok'{queue = QQ, message_count = 0, consumer_count = 0},
    DeclareRslt0 = declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]),
    ?assertMatch(ExpectedDeclareRslt0, DeclareRslt0),

    ok = publish(Ch, QQ),

    ok = subscribe(Ch, QQ, false),

    receive
        {#'basic.deliver'{delivery_tag = DeliveryTag}, _} ->
            R = #'basic.reject'{delivery_tag = DeliveryTag, requeue = true},
            ok = amqp_channel:cast(Ch, R)
    after ?TIMEOUT ->
        flush(100),
        ct:fail("basic.deliver timeout")
    end,

    ok = cancel(Ch),

    receive
        #'basic.cancel_ok'{consumer_tag = <<"ctag">>} -> ok
    after ?TIMEOUT ->
        flush(100),
        ct:fail("basic.cancel_ok timeout")
    end,

    D = #'queue.declare'{queue = QQ, passive = true,
                         arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]},

    F = fun() ->
            #'queue.declare_ok'{queue = QQ,
                                message_count = MC,
                                consumer_count = CC} = amqp_channel:call(Ch, D),
            MC =:= 1 andalso CC =:= 0
        end,
    rabbit_ct_helpers:await_condition(F, 30000),

    ok = rabbit_ct_client_helpers:close_channel(Ch).

cancel_consumer_gh_12424(Config) ->
    QQ = ?config(queue_name, Config),

    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    ExpectedDeclareRslt0 = #'queue.declare_ok'{queue = QQ, message_count = 0, consumer_count = 0},
    DeclareRslt0 = declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]),
    ?assertMatch(ExpectedDeclareRslt0, DeclareRslt0),

    ok = publish(Ch, QQ),

    ok = subscribe(Ch, QQ, false),

    DeliveryTag = receive
                      {#'basic.deliver'{delivery_tag = DT}, _} ->
                          DT
                  after ?TIMEOUT ->
                            flush(100),
                            ct:fail("basic.deliver timeout")
                  end,

    ok = cancel(Ch),

    R = #'basic.reject'{delivery_tag = DeliveryTag, requeue = false},
    ok = amqp_channel:cast(Ch, R),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),

    ok.

queue_declare_passive_consumer_count(Config) ->
    QQ = ?config(queue_name, Config),

    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    ExpectedDeclareRslt0 = #'queue.declare_ok'{queue = QQ, message_count = 0, consumer_count = 0},
    DeclareRslt0 = declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]),
    ?assertMatch(ExpectedDeclareRslt0, DeclareRslt0),

    ok = subscribe(Ch, QQ, false),

    ExpectedDeclareRslt1 = #'queue.declare_ok'{queue = QQ, message_count = 0, consumer_count = 1},
    DeclareRslt1 = amqp_channel:call(Ch, #'queue.declare'{queue = QQ, passive = true}),
    ?assertMatch(ExpectedDeclareRslt1, DeclareRslt1),

    ok = cancel(Ch),

    ExpectedDeclareRslt2 = #'queue.declare_ok'{queue = QQ, message_count = 0, consumer_count = 0},
    DeclareRslt2 = amqp_channel:call(Ch, #'queue.declare'{queue = QQ, passive = true}),
    ?assertMatch(ExpectedDeclareRslt2, DeclareRslt2),

    ok.

    %% Test the scenario where a message is published to a quorum queue
cancel_and_consume_with_same_tag(Config) ->
    %% https://github.com/rabbitmq/rabbitmq-server/issues/5927
    QQ = ?config(queue_name, Config),

    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    ExpectedDeclareRslt0 = #'queue.declare_ok'{queue = QQ, message_count = 0, consumer_count = 0},
    DeclareRslt0 = declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]),
    ?assertMatch(ExpectedDeclareRslt0, DeclareRslt0),

    ok = publish(Ch, QQ, <<"msg1">>),

    ok = subscribe(Ch, QQ, false),

    DeliveryTag = receive
                      {#'basic.deliver'{delivery_tag = D},
                       #amqp_msg{payload = <<"msg1">>}} ->
                          D
                  after ?TIMEOUT ->
                            flush(100),
                            ct:fail("basic.deliver timeout")
                  end,

    ok = cancel(Ch),

    ok = subscribe(Ch, QQ, false),

    ok = publish(Ch, QQ, <<"msg2">>),

    receive
        {#'basic.deliver'{delivery_tag = _},
         #amqp_msg{payload = <<"msg2">>}} ->
            ok
    after ?TIMEOUT ->
              flush(100),
              ct:fail("basic.deliver timeout 2")
    end,


    amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag,
                                       multiple = true}),

    ok = cancel(Ch),



    ok.

single_active_cancel_and_consume_with_same_tag(Config) ->
    QQ = ?config(queue_name, Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    ChA = rabbit_ct_client_helpers:open_channel(Config, Server),
    ChB = rabbit_ct_client_helpers:open_channel(Config, Server),
    Args = [{<<"x-queue-type">>, longstr, <<"quorum">>},
            {<<"x-single-active-consumer">>, bool, true}],
    ?assertEqual({'queue.declare_ok', QQ, 0, 0}, declare(ChA, QQ, Args)),
    Priority = [{<<"x-priority">>, long, 10}],
    ok = publish(ChA, QQ, <<"msg1">>),
    ok = subscribe(ChA, QQ, false, <<"a">>, Priority),
    DeliveryTag = receive
                      {#'basic.deliver'{consumer_tag = <<"a">>,
                                        delivery_tag = D},
                       #amqp_msg{payload = <<"msg1">>}} ->
                          D
                  after ?TIMEOUT ->
                            flush(100),
                            ct:fail("basic.deliver timeout")
                  end,
    ok = subscribe(ChB, QQ, false, <<"b">>, []),
    #'basic.cancel_ok'{} =
        amqp_channel:call(ChA, #'basic.cancel'{consumer_tag = <<"a">>}),
    ok = subscribe(ChA, QQ, false, <<"a">>, Priority),
    ok = publish(ChA, QQ, <<"msg2">>),
    receive
        {#'basic.deliver'{consumer_tag = <<"a">>},
         #amqp_msg{payload = <<"msg2">>}} ->
            ok
    after ?TIMEOUT ->
              flush(100),
              ct:fail("basic.deliver timeout 2")
    end,
    amqp_channel:cast(ChA, #'basic.ack'{delivery_tag = DeliveryTag}),
    ok = rabbit_ct_client_helpers:close_channel(ChA),
    receive
        {#'basic.deliver'{consumer_tag = <<"b">>,
                          delivery_tag = DeliveryTagB,
                          redelivered = true},
         #amqp_msg{payload = <<"msg2">>}} ->
            amqp_channel:cast(ChB, #'basic.ack'{delivery_tag = DeliveryTagB})
    after ?TIMEOUT ->
              flush(100),
              ct:fail("basic.deliver timeout 3")
    end,
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]).

validate_messages_on_queue(Config) ->
    QQ = ?config(queue_name, Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    #'queue.declare_ok'{} = declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}]),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    amqp_channel:register_confirm_handler(Ch, self()),
    Messages = [begin
                    M = <<I:8000/integer>>,
                    publish(Ch, QQ, M),
                    M
                end || I <- lists:seq(1, 200)],
    amqp_channel:wait_for_confirms_or_die(Ch),
    validate_queue(Ch, QQ, Messages),

    ok.

amqpl_headers(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    Headers1Sent = undefined,
    Headers2Sent = [],
    [ok = amqp_channel:cast(
            Ch,
            #'basic.publish'{routing_key = QQ},
            #amqp_msg{props = #'P_basic'{headers = HeadersSent,
                                         delivery_mode = 2}}) ||
     HeadersSent <- [Headers1Sent, Headers2Sent]],
    RaName = ra_name(QQ),
    wait_for_messages_ready(Servers, RaName, 2),

    {#'basic.get_ok'{},
     #amqp_msg{props = #'P_basic'{headers = Headers1Received}}
    } = amqp_channel:call(Ch, #'basic.get'{queue = QQ}),

    {#'basic.get_ok'{delivery_tag = DeliveryTag},
     #amqp_msg{props = #'P_basic'{headers = Headers2Received}}
    } = amqp_channel:call(Ch, #'basic.get'{queue = QQ}),

    ?assertEqual(undefined, Headers1Received),
    ?assertEqual([], Headers2Received),

    ok = amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag,
                                            multiple = true}).

leader_health_check(Config) ->
    VHost1 = <<"vhost1">>,
    VHost2 = <<"vhost2">>,

    set_up_vhost(Config, VHost1),
    set_up_vhost(Config, VHost2),

    %% check empty vhost
    ?assertEqual([],
        rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
            [<<".*">>, VHost1])),
    ?assertEqual([],
        rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
            [<<".*">>, across_all_vhosts])),

    Conn1 = rabbit_ct_client_helpers:open_unmanaged_connection(Config, 0, VHost1),
    {ok, Ch1} = amqp_connection:open_channel(Conn1),

    Conn2 = rabbit_ct_client_helpers:open_unmanaged_connection(Config, 0, VHost2),
    {ok, Ch2} = amqp_connection:open_channel(Conn2),

    Qs1 = [<<"Q.1">>, <<"Q.2">>, <<"Q.3">>],
    Qs2 = [<<"Q.4">>, <<"Q.5">>, <<"Q.6">>],

    %% in vhost1
    [?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch1, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}]))
        || Q <- Qs1],

    %% in vhost2
    [?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch2, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}]))
        || Q <- Qs2],

    %% test sucessful health checks in vhost1, vhost2, across_all_vhosts
    ?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<".*">>, VHost1])),
    ?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.*">>, VHost1])),
    [?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [Q, VHost1])) || Q <- Qs1],

    ?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<".*">>, VHost2])),
    ?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.*">>, VHost2])),
    [?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [Q, VHost2])) || Q <- Qs2],

    ?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<".*">>, across_all_vhosts])),
    ?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.*">>, across_all_vhosts])),

    Qs = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, list, []),

    [{_Q1_ClusterName, _Q1Res},
     {_Q2_ClusterName, _Q2Res},
     {_Q3_ClusterName, _Q3Res},
     {_Q4_ClusterName, _Q4Res},
     {_Q5_ClusterName, _Q5Res},
     {_Q6_ClusterName, _Q6Res}] = QQ_Clusters =
        lists:usort(
            [begin
                {ClusterName, _} = amqqueue:get_pid(Q),
                {ClusterName, amqqueue:get_name(Q)}
            end
                || Q <- Qs, amqqueue:get_type(Q) == rabbit_quorum_queue]),

    [rabbit_ct_broker_helpers:rpc(Config, 0, ra_leaderboard, clear, [Q_ClusterName])
     || {Q_ClusterName, _} <- QQ_Clusters],
    ?assertEqual([], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<".*">>, across_all_vhosts])),

    Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    [Q1Data, Q2Data, Q3Data, Q4Data, Q5Data, Q6Data] = QQ_Data =
        [begin
            [ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, stop_server,
                                               [{Q_ClusterName, S}])
             || S <- Servers],
            rabbit_ct_broker_helpers:rpc(Config, 0, amqqueue, to_printable, [Q_Res, rabbit_quorum_queue])
         end
            || {Q_ClusterName, Q_Res} <- QQ_Clusters],

    %% test failed health checks in vhost1, vhost2, across_all_vhosts
    ?assertEqual([Q1Data], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.1">>, VHost1])),
    ?assertEqual([Q2Data], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.2">>, VHost1])),
    ?assertEqual([Q3Data], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.3">>, VHost1])),
    ?assertEqual([Q1Data, Q2Data, Q3Data],
        lists:usort(rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                        [<<".*">>, VHost1]))),
    ?assertEqual([Q1Data, Q2Data, Q3Data],
        lists:usort(rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                        [<<"Q.*">>, VHost1]))),

    ?assertEqual([Q4Data], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.4">>, VHost2])),
    ?assertEqual([Q5Data], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.5">>, VHost2])),
    ?assertEqual([Q6Data], rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                                      [<<"Q.6">>, VHost2])),
    ?assertEqual([Q4Data, Q5Data, Q6Data],
        lists:usort(rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                        [<<".*">>, VHost2]))),
    ?assertEqual([Q4Data, Q5Data, Q6Data],
        lists:usort(rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                        [<<"Q.*">>, VHost2]))),

    ?assertEqual(QQ_Data,
        lists:usort(rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                        [<<"Q.*">>, across_all_vhosts]))),
    ?assertEqual(QQ_Data,
        lists:usort(rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, leader_health_check,
                        [<<"Q.*">>, across_all_vhosts]))),

    [ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, restart_server,
                                       [{Q_ClusterName, S}])
     || {Q_ClusterName, _} <- QQ_Clusters, S <- Servers],

    %% cleanup
    [?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch1, #'queue.delete'{queue = Q}))
        || Q <- Qs1],
    [?assertMatch(#'queue.delete_ok'{},
                 amqp_channel:call(Ch1, #'queue.delete'{queue = Q}))
        || Q <- Qs2],

    amqp_connection:close(Conn1),
    amqp_connection:close(Conn2).


leader_health_check_node_without_replica(Config) ->
    [_Server0, Server1 | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server1),
    Q = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                 {<<"x-quorum-initial-group-size">>, long, 2}])),
    {ok, Q0} = rpc:call(Server1, rabbit_amqqueue, lookup, [Q, <<"/">>]),
    [NodeWithoutReplica] = Servers -- rabbit_queue_type:get_nodes(Q0),
    ?assertEqual(undefined,
                 rpc:call(NodeWithoutReplica, ra_leaderboard, lookup_leader, [ra_name(Q)])),
    ?awaitMatch([], leader_health_check(NodeWithoutReplica, Q), ?TIMEOUT).

leader_health_check_member_down(Config) ->
    [Server0 | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server0),
    Q = ?config(queue_name, Config),
    RaName = ra_name(Q),
    ?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    {ok, _, {_, Leader}} = ra:members({RaName, Server0}),
    [Follower | _] = Servers -- [Leader],

    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, stop_server,
                                      [{RaName, Follower}]),
    ?awaitMatch([], leader_health_check(Server0, Q), ?TIMEOUT),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, restart_server,
                                      [{RaName, Follower}]),
    ?awaitMatch({ok, _, _}, ra:members({local, {RaName, Follower}}), ?TIMEOUT),

    {ok, _, {_, CurrentLeader}} = ra:members({RaName, Server0}),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, stop_server,
                                      [{RaName, CurrentLeader}]),
    [Survivor | _] = Servers -- [CurrentLeader],
    ?awaitMatch([], leader_health_check(Survivor, Q), ?TIMEOUT).

leader_health_check(Node, Q) ->
    try
        rpc:call(Node, rabbit_quorum_queue, leader_health_check, [Q, <<"/">>], 90_000)
    catch
        _:Reason -> {error, Reason}
    end.

leader_locator_client_local(Config) ->
    [Server1 | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Q = ?config(queue_name, Config),

    [begin
         Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
         ?assertEqual({'queue.declare_ok', Q, 0, 0},
                      declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                      {<<"x-queue-leader-locator">>, longstr, <<"client-local">>}])),
         ?assertMatch({ok, _, {_, Server = _Leader}},
                      ra:members({ra_name(Q), Server1})),
         ?assertMatch(#'queue.delete_ok'{},
                      amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     end || Server <- Servers].

leader_locator_balanced(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Qs = [?config(queue_name, Config),
          ?config(alt_queue_name, Config),
          ?config(alt_2_queue_name, Config)],

    Leaders = [begin
                   ?assertMatch({'queue.declare_ok', Q, 0, 0},
                                declare(Ch, Q,
                                        [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                         {<<"x-queue-leader-locator">>, longstr, <<"balanced">>}])),
                   {ok, _, {_, Leader}} = ra:members({ra_name(Q), Server}),
                   Leader
               end || Q <- Qs],
    ?assertEqual(3, sets:size(sets:from_list(Leaders))),

    [?assertMatch(#'queue.delete_ok'{},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- Qs].

leader_locator_balanced_maintenance(Config) ->
    [S1, S2, S3] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, S1),
    Qs = [?config(queue_name, Config),
          ?config(alt_queue_name, Config),
          ?config(alt_2_queue_name, Config)],

    true = rabbit_ct_broker_helpers:mark_as_being_drained(Config, S2),
    Leaders = [begin
                   ?assertMatch({'queue.declare_ok', Q, 0, 0},
                                declare(Ch, Q,
                                        [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                         {<<"x-queue-leader-locator">>, longstr, <<"balanced">>}])),
                   {ok, _, {_, Leader}} = ra:members({ra_name(Q), S1}),
                   Leader
               end || Q <- Qs],
    ?assert(lists:member(S1, Leaders)),
    ?assertNot(lists:member(S2, Leaders)),
    ?assert(lists:member(S3, Leaders)),

    true = rabbit_ct_broker_helpers:unmark_as_being_drained(Config, S2),
    [?assertMatch(#'queue.delete_ok'{},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- Qs].

leader_locator_balanced_random_maintenance(Config) ->
    [S1, S2, _S3] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, S1),
    Q = ?config(queue_name, Config),

    true = rabbit_ct_broker_helpers:mark_as_being_drained(Config, S2),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                      [rabbit, queue_leader_locator, <<"balanced">>]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, set_env,
                                      [rabbit, queue_count_start_random_selection, 0]),

    Leaders = [begin
                   ?assertMatch({'queue.declare_ok', Q, 0, 0},
                                declare(Ch, Q,
                                        [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                         {<<"x-quorum-initial-group-size">>, long, 2}])),
                   {ok, [{_, R1}, {_, R2}], {_, Leader}} = ra:members({ra_name(Q), S1}),
                   ?assert(lists:member(R1, Servers)),
                   ?assert(lists:member(R2, Servers)),
                   ?assertMatch(#'queue.delete_ok'{},
                                amqp_channel:call(Ch, #'queue.delete'{queue = Q})),
                   Leader
               end || _ <- lists:seq(1, 10)],

    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, unset_env,
                                      [rabbit, queue_leader_locator]),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, application, unset_env,
                                      [rabbit, queue_count_start_random_selection]),
    true = rabbit_ct_broker_helpers:unmark_as_being_drained(Config, S2),
    %% assert after resetting maintenance mode else other tests may also fail
    ?assertNot(lists:member(S2, Leaders)),
    ok.

leader_locator_policy(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Qs = [?config(queue_name, Config),
          ?config(alt_queue_name, Config),
          ?config(alt_2_queue_name, Config)],
    PolicyName = <<"my-leader-locator">>,
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, PolicyName, <<"leader_locator_policy_.*">>, <<"queues">>,
           [{<<"queue-leader-locator">>, <<"balanced">>}]),

    Leaders = [begin
                   ?assertMatch({'queue.declare_ok', Q, 0, 0},
                                declare(Ch, Q,
                                        [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
                   {ok, _, {_, Leader}} = ra:members({ra_name(Q), Server}),
                   Leader
               end || Q <- Qs],

    [?assertMatch(#'queue.delete_ok'{},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- Qs],
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, PolicyName),

    ?assertEqual(3, length(lists:usort(Leaders))),
    ok.

select_nodes_with_least_replicas(Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    Qs = [?config(queue_name, Config),
          ?config(alt_queue_name, Config)],
    Members = [begin
                   ?assertMatch({'queue.declare_ok', Q, 0, 0},
                                declare(Ch, Q,
                                        [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                         {<<"x-quorum-initial-group-size">>, long, 3}])),
                   {ok, Members0, _} = ra:members({ra_name(Q), Server}),
                   ?assertEqual(3, length(Members0)),
                   lists:map(fun({_, N}) -> N end, Members0)
               end || Q <- Qs],
    %% Assert that second queue selected the nodes where first queue does not have replicas.
    ?assertEqual(5, sets:size(sets:from_list(lists:flatten(Members)))),

    [?assertMatch(#'queue.delete_ok'{},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- Qs].

select_nodes_with_least_replicas_node_down(Config) ->
    [S1, S2 | _ ] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    ?assertEqual(ok, rabbit_control_helper:command(stop_app, S2)),
    RunningNodes = lists:delete(S2, Servers),
    Ch = rabbit_ct_client_helpers:open_channel(Config, S1),
    Qs = [?config(queue_name, Config),
          ?config(alt_queue_name, Config)],

    Members = [begin
                   ?assertMatch({'queue.declare_ok', Q, 0, 0},
                                declare(Ch, Q,
                                        [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                         {<<"x-quorum-initial-group-size">>, long, 3}])),
                   {ok, Members0, _} = ra:members({ra_name(Q), S1}),
                   ?assertEqual(3, length(Members0)),
                   lists:map(fun({_, N}) -> N end, Members0)
               end || Q <- Qs],
    %% Assert that
    %% 1. no replicas got placed on a node which is down because there are sufficient running nodes, and
    %% 2. second queue selected the nodes where first queue does not have replicas.
    ?assert(same_elements(lists:flatten(Members), RunningNodes)),

    ?assertEqual(ok, rabbit_control_helper:command(start_app, S2)),
    [?assertMatch(#'queue.delete_ok'{},
                  amqp_channel:call(Ch, #'queue.delete'{queue = Q}))
     || Q <- Qs].

requeue_multiple_true(Config) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, 3}])),
    Num = 100,
    Payloads = [integer_to_binary(N) || N <- lists:seq(1, Num)],
    [publish(Ch, QQ, P) || P <- Payloads],

    amqp_channel:subscribe(Ch, #'basic.consume'{queue = QQ}, self()),
    receive #'basic.consume_ok'{} -> ok
    end,

    DTags = [receive {#'basic.deliver'{redelivered = false,
                                       delivery_tag = D},
                      #amqp_msg{payload = P0}} ->
                         ?assertEqual(P, P0),
                         D
             after ?TIMEOUT -> ct:fail({basic_deliver_timeout, P, ?LINE})
             end || P <- Payloads],

    %% Requeue all messages.
    ok = amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = lists:last(DTags),
                                             multiple = true,
                                             requeue = true}),

    %% We expect to get all messages re-delivered in the order in which we requeued
    %% (which is the same order as messages were sent to us previously).
    [receive {#'basic.deliver'{redelivered = true},
              #amqp_msg{payload = P1}} ->
                 ?assertEqual(P, P1)
     after ?TIMEOUT -> ct:fail({basic_deliver_timeout, P, ?LINE})
     end || P <- Payloads],

    ?assertEqual(#'queue.delete_ok'{message_count = 0},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})).

requeue_multiple_false(Config) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delivery-limit">>, long, 3}])),
    Num = 100,
    Payloads = [integer_to_binary(N) || N <- lists:seq(1, Num)],
    [publish(Ch, QQ, P) || P <- Payloads],

    amqp_channel:subscribe(Ch, #'basic.consume'{queue = QQ}, self()),
    receive #'basic.consume_ok'{} -> ok
    end,

    DTags = [receive {#'basic.deliver'{redelivered = false,
                                       delivery_tag = D},
                      #amqp_msg{payload = P0}} ->
                         ?assertEqual(P, P0),
                         D
             after ?TIMEOUT -> ct:fail({basic_deliver_timeout, P, ?LINE})
             end || P <- Payloads],

    %% The delivery tags we received via AMQP 0.9.1 are ordered from 1-100.
    %% Sanity check:
    ?assertEqual(lists:seq(1, Num), DTags),

    %% Requeue each message individually in random order.
    Tuples = [{rand:uniform(), D} || D <- DTags],
    DTagsShuffled = [D || {_, D} <- lists:sort(Tuples)],
    [ok = amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = D,
                                              multiple = false,
                                              requeue = true})
     || D <- DTagsShuffled],

    %% We expect to get all messages re-delivered in the order in which we requeued.
    [receive {#'basic.deliver'{redelivered = true},
              #amqp_msg{payload = P1}} ->
                 ?assertEqual(integer_to_binary(D), P1)
     after ?TIMEOUT -> ct:fail({basic_deliver_timeout, ?LINE})
     end || D <- DTagsShuffled],

    ?assertEqual(#'queue.delete_ok'{message_count = 0},
                 amqp_channel:call(Ch, #'queue.delete'{queue = QQ})).

replica_states(Config) ->
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),

    [?assertEqual({'queue.declare_ok', Q, 0, 0},
                 declare(Ch, Q, [{<<"x-queue-type">>, longstr, <<"quorum">>}]))
        || Q <- [<<"Q1">>, <<"Q2">>, <<"Q3">>]],

    Qs = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, list, []),

    [Q1_ClusterName, Q2_ClusterName, Q3_ClusterName] =
        [begin
            {ClusterName, _} = amqqueue:get_pid(Q),
            ClusterName
         end
            || Q <- Qs, amqqueue:get_type(Q) == rabbit_quorum_queue],

    Result1 = rabbit_misc:append_rpc_all_nodes(Servers, rabbit_quorum_queue, all_replica_states, []),
    ct:pal("all replica states: ~tp", [Result1]),

    lists:map(fun({_Node, ReplicaStates}) ->
                ?assert(maps:is_key(Q1_ClusterName, ReplicaStates)),
                ?assert(maps:is_key(Q2_ClusterName, ReplicaStates)),
                ?assert(maps:is_key(Q3_ClusterName, ReplicaStates))
             end, Result1),

    %% Unregister a few queues (same outcome of 'noproc')
    rabbit_ct_broker_helpers:rpc(Config, Server, erlang, unregister, [Q2_ClusterName]),
    rabbit_ct_broker_helpers:rpc(Config, Server, erlang, unregister, [Q3_ClusterName]),

    ?assert(undefined == rabbit_ct_broker_helpers:rpc(Config, Server, erlang, whereis, [Q2_ClusterName])),
    ?assert(undefined == rabbit_ct_broker_helpers:rpc(Config, Server, erlang, whereis, [Q3_ClusterName])),

    Result2 = rabbit_misc:append_rpc_all_nodes(Servers, rabbit_quorum_queue, all_replica_states, []),
    ct:pal("replica states with a node missing Q1 and Q2: ~tp", [Result2]),

    lists:map(fun({Node, ReplicaStates}) ->
                if Node == Server ->
                    ?assert(maps:is_key(Q1_ClusterName, ReplicaStates)),
                    ?assertNot(maps:is_key(Q2_ClusterName, ReplicaStates)),
                    ?assertNot(maps:is_key(Q3_ClusterName, ReplicaStates));
                true ->
                    ?assert(maps:is_key(Q1_ClusterName, ReplicaStates)),
                    ?assert(maps:is_key(Q2_ClusterName, ReplicaStates)),
                    ?assert(maps:is_key(Q3_ClusterName, ReplicaStates))
                end
             end, Result2).

% Testcase motivated by : https://github.com/rabbitmq/rabbitmq-server/discussions/13131
restart_after_queue_reincarnation(Config) ->
    case rabbit_ct_broker_helpers:is_feature_flag_enabled(
           Config, track_qq_members_uids) of
        true ->
            restart_after_queue_reincarnation_(Config);
        false ->
            {skip, "queue reincarnation protection requires track_qq_members_uids ff"}
    end.

restart_after_queue_reincarnation_(Config) ->
    [S1, _, S3] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, S1),
    QName = <<"QQ">>,

    QsBefore = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, list, []),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    [Q] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, list, []) -- QsBefore,
    VHost = amqqueue:get_vhost(Q),

    MessagesPublished = 1000,
    publish_many(Ch, QName, MessagesPublished),

    %% Trigger a snapshot by purging the queue.
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_queue_type, purge, [Q]),

    %% Stop S3
    rabbit_ct_broker_helpers:mark_as_being_drained(Config, S3),
    ?assertEqual(ok, rabbit_control_helper:command(stop_app, S3)),

    %% Delete and re-declare queue with the same name.
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, delete, [Q,false,false,<<"dummy_user">>]),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% The delete could not delete the member on S3, so the queue is declared
    %% again under another Ra name.
    {ok, Q1} = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, lookup,
                                            [amqqueue:get_name(Q)]),
    {OldRaName, _} = amqqueue:get_pid(Q),
    {NewRaName, _} = amqqueue:get_pid(Q1),
    ?assertNotEqual(OldRaName, NewRaName),
    St1 = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, status, [VHost, QName]),
    Status0 = [{proplists:get_value(<<"Node Name">>, S), S} || S <- St1],
    S3_Status1 = proplists:get_value(S3, Status0),
    ?assertEqual(noproc, proplists:get_value(<<"Raft State">>, S3_Status1)),

    %% Restart S3
    ?assertEqual(ok, rabbit_control_helper:command(start_app, S3)),

    ?awaitMatch(true, begin
                          %% Now all three nodes should have the new state.
                          % They are either leader or follower.
                          Status2 = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, status, [VHost, QName]),
                          lists:all(
                            fun(NodeStatus) ->
                                    NodeRaftState = proplists:get_value(<<"Raft State">>, NodeStatus),
                                    lists:member(NodeRaftState, [leader, follower])
                            end, Status2)
                      end, ?DEFAULT_AWAIT),
    ?awaitMatch(true, begin
        Status2 = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_quorum_queue, status, [VHost, QName]),

        % Remove "Node Name" and "Raft State" from the status.
        Status3 = [NE1, NE2, NE3]= [
            begin
                R = proplists:delete(<<"Node Name">>, NodeEntry),
                proplists:delete(<<"Raft State">>, R)
            end || NodeEntry <- Status2],
        % Check all other properties have same value on all nodes.
        ct:pal("Status3: ~tp", [Status3]),
        lists:all(fun({A, B}) -> A == B end, [ {V, proplists:get_value(K, NE2)} || {K, V} <- NE1]) andalso
        lists:all(fun({A, B}) -> A == B end, [ {V, proplists:get_value(K, NE3)} || {K, V} <- NE1])
    end, ?DEFAULT_AWAIT).

% Testcase motivated by : https://github.com/rabbitmq/rabbitmq-server/issues/12366
no_messages_after_queue_reincarnation(Config) ->
    no_messages_after_queue_reincarnation_(Config).

no_messages_after_queue_reincarnation_(Config) ->
    [S1, S2, S3] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, S1),
    QName = <<"QQ">>,

    QsBefore = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, list, []),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    [Q] = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, list, []) -- QsBefore,

    publish(Ch, QName, <<"msg1">>),
    publish(Ch, QName, <<"msg2">>),

    %% Stop S3
    rabbit_ct_broker_helpers:mark_as_being_drained(Config, S3),
    ?assertEqual(ok, rabbit_control_helper:command(stop_app, S3)),

    qos(Ch, 1, false),
    subscribe(Ch, QName, false, <<"tag0">>, [], 500),
    DeliveryTag = receive
        {#'basic.deliver'{delivery_tag = DT}, #amqp_msg{}} ->
            receive
                {#'basic.deliver'{consumer_tag = <<"tag0">>}, #amqp_msg{}} ->
                    ct:fail("did not expect the second one")
            after 500 ->
                DT
            end
    after 500 ->
            ct:fail("Expected some delivery, but got none")
    end,

    %% Delete and re-declare queue with the same name.
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_amqqueue, delete, [Q,false,false,<<"dummy_user">>]),
    ?assertEqual({'queue.declare_ok', QName, 0, 0},
                 declare(Ch, QName, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% Bumping term in online nodes
    rabbit_ct_broker_helpers:rpc(Config, 1, rabbit_quorum_queue, transfer_leadership, [Q, S2]),

    %% Restart S3
    ?assertEqual(ok, rabbit_control_helper:command(start_app, S3)),

    ok = amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag,
                                       multiple     = false}),
    %% No message should be delivered after reincarnation
    receive
        {#'basic.deliver'{consumer_tag = <<"tag0">>}, #amqp_msg{}} ->
            ct:fail("Expected no deliveries, but got one")
    after 500 ->
            ok
    end.

consumer_timeout(Config) ->
    check_quorum_queues_v8_compat(Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),

    % rabbit_ct_client_helpers:open_unmanaged_connection(_),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    qos(Ch, 2, false),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    %% consumer with default priority
    Tag1 = <<"ctag1">>,
    amqp_channel:subscribe(Ch,
                           #'basic.consume'{queue = QQ,
                                            arguments = [{"x-consumer-timeout",
                                                          long, 1000}],
                                            no_ack = false,
                                            consumer_tag = Tag1},
                           self()),
    receive
        #'basic.consume_ok'{consumer_tag = Tag1} ->
             ok
    end,

    publish(Ch, QQ),
    %% Tag1 should receive the message but we don't ack it
    _DT1 = receive
               {#'basic.deliver'{delivery_tag = D1,
                                 consumer_tag = Tag1}, _} ->
                   D1
           after ?TIMEOUT ->
                     flush(100),
                     ct:fail("basic.deliver timeout")
           end,
    receive
        #'basic.cancel'{consumer_tag = Tag1} ->
            amqp_channel:cast(Ch, #'basic.cancel_ok'{consumer_tag = Tag1})
    after ?TIMEOUT ->
              flush(100),
              ct:fail("basic.cancel timeout")
    end,
    %% Asset consumer is gone from the queue
    RaName = ra_name(QQ),
    ?awaitMatch({ok, #{machine := #{num_consumers := 0}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    flush(1),
    ok.

consumer_disconnected_timeout_queue_arg(Config) ->
    check_quorum_queues_v8_compat(Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    CustomTimeout = 30000,
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>},
                          {<<"x-consumer-disconnected-timeout">>, long, CustomTimeout}])),
    RaName = ra_name(QQ),
    ?awaitMatch({ok, #{machine := #{config := #{consumer_disconnected_timeout := CustomTimeout}}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    ok.

consumer_disconnected_timeout_policy(Config) ->
    check_quorum_queues_v8_compat(Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    CustomTimeout = 45000,
    ok = rabbit_ct_broker_helpers:set_policy(
           Config, 0, <<"consumer-disconnected-timeout-policy">>,
           QQ, <<"quorum_queues">>,
           [{<<"consumer-disconnected-timeout">>, CustomTimeout}]),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    ?awaitMatch({ok, #{machine := #{config := #{consumer_disconnected_timeout := CustomTimeout}}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    ok = rabbit_ct_broker_helpers:clear_policy(Config, 0, <<"consumer-disconnected-timeout-policy">>),
    ok.

consumer_disconnected_timeout_global(Config) ->
    check_quorum_queues_v8_compat(Config),
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    CustomTimeout = 120000,
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, set_env,
           [rabbit, consumer_disconnected_timeout, CustomTimeout]),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ,
                         [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    RaName = ra_name(QQ),
    ?awaitMatch({ok, #{machine := #{config := #{consumer_disconnected_timeout := CustomTimeout}}}, _},
                ra:member_overview({RaName, Server}),
                ?DEFAULT_AWAIT),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, unset_env,
           [rabbit, consumer_disconnected_timeout]),
    ok.

%%----------------------------------------------------------------------------

same_elements(L1, L2)
  when is_list(L1), is_list(L2) ->
    lists:usort(L1) =:= lists:usort(L2).

declare(Ch, Q) ->
    declare(Ch, Q, []).

declare(Ch, Q, Args) ->
    amqp_channel:call(Ch, #'queue.declare'{queue     = Q,
                                           durable   = true,
                                           auto_delete = false,
                                           arguments = Args}).

declare_passive(Ch, Q, Args) ->
    amqp_channel:call(Ch, #'queue.declare'{queue = Q,
                                           durable = true,
                                           auto_delete = false,
                                           passive = true,
                                           arguments = Args}).

set_up_vhost(Config, VHost) ->
    rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost).

assert_queue_type(Server, Q, Expected) ->
    assert_queue_type(Server, <<"/">>, Q, Expected).

assert_queue_type(Server, VHost, Q, Expected) ->
    Actual = get_queue_type(Server, VHost, Q),
    Expected = Actual.

get_queue_type(Server, VHost, Q0) ->
    QNameRes = rabbit_misc:r(VHost, queue, Q0),
    {ok, Q1} = rpc:call(Server, rabbit_amqqueue, lookup, [QNameRes]),
    amqqueue:get_type(Q1).

count_online_nodes(Server, VHost, Q0) ->
    QNameRes = rabbit_misc:r(VHost, queue, Q0),
    Info = rpc:call(Server, rabbit_quorum_queue, infos, [QNameRes, [online]]),
    length(proplists:get_value(online, Info, [])).

%% A new leader rejects membership changes until it has committed an entry
%% in its term.
await_cluster_change_permitted(Server, QQ) ->
    RaName = ra_name(QQ),
    rabbit_ct_helpers:await_condition(
      fun() ->
              case rpc:call(Server, ra, members, [{RaName, Server}]) of
                  {ok, _, {_, LeaderNode} = Leader} ->
                      case rpc:call(LeaderNode, ra, member_overview, [Leader]) of
                          {ok, #{leader_id := Leader,
                                 cluster_change_permitted := true}, _} ->
                              true;
                          _ ->
                              false
                      end;
                  _ ->
                      false
              end
      end).

%% Delayed retry tests

delayed_retry_disabled(Config) ->
    check_quorum_queues_v8_compat(Config),
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),
    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    DeliveryTag = basic_get_tag(Ch, QQ, false),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag,
                                        multiple = false,
                                        requeue = true}),
    %% Message should be immediately available (not delayed)
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    %% Should be able to get it right away
    _ = basic_get_tag(Ch, QQ, true),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok.

delayed_retry_all(Config) ->
    check_quorum_queues_v8_compat(Config),
    [Server | _] = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delayed-retry-type">>, longstr, <<"all">>},
                                  {<<"x-delayed-retry-min">>, long, 2000}])),
    RaName = ra_name(QQ),
    publish(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    DeliveryTag = basic_get_tag(Ch, QQ, false),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag,
                                        multiple = false,
                                        requeue = true}),
    %% Message should be delayed - not ready
    wait_for_messages(Config, [[QQ, <<"1">>, <<"0">>, <<"0">>]]),
    %% Verify delayed message count in overview
    Overview1 = machine_overview({RaName, Server}),
    ?assertEqual(1, maps:get(num_delayed_messages, Overview1)),
    ?assert(is_integer(maps:get(next_delayed_at, Overview1))),
    %% After delay expires, message becomes ready
    timer:sleep(2000),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    %% Delayed count should be 0 now
    Overview2 = machine_overview({RaName, Server}),
    ?assertEqual(0, maps:get(num_delayed_messages, Overview2)),
    ?assertEqual(undefined, maps:get(next_delayed_at, Overview2)),
    _ = basic_get_tag(Ch, QQ, true),
    wait_for_messages(Config, [[QQ, <<"0">>, <<"0">>, <<"0">>]]),
    ok.

delayed_retry_failed(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% Test that only failed deliveries are delayed with type=failed
    {_Connection, Session, LinkPair} = Init = init(Config),
    QQ = ?config(queue_name, Config),
    Addr = rabbitmq_amqp_address:queue(QQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QQ,
                #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>},
                                 <<"x-delayed-retry-type">> => {utf8, <<"failed">>},
                                 <<"x-delayed-retry-min">> => {ulong, 2000}}}),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Addr),
    wait_for_credit(Sender),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"t1">>, <<"m1">>)),
    ok = wait_for_accepts(1),
    ok = detach_link_sync(Sender),

    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, Addr, unsettled),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M1 = receive {amqp10_msg, Receiver, Msg1} -> Msg1
         after 5000 -> ct:fail({missing_msg, ?LINE})
         end,
    %% Return with delivery_failed=false - should NOT be delayed
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M1),
                                           amqp10_msg:delivery_id(M1),
                                           true,
                                           {modified, false, false, #{}}),
    %% Message should be immediately ready
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M2 = receive {amqp10_msg, Receiver, Msg2} -> Msg2
         after 1000 -> ct:fail({missing_msg, ?LINE})
         end,
    %% Now return with delivery_failed=true - should be delayed
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M2),
                                           amqp10_msg:delivery_id(M2),
                                           true,
                                           {modified, true, false, #{}}),
    %% Message should NOT be immediately available
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    receive {amqp10_msg, Receiver, _} ->
                ct:fail(message_should_be_delayed)
    after 500 -> ok
    end,
    ok = detach_link_sync(Receiver),
    ok = close(Init).

delayed_retry_returned(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% Test that only non-failed returns are delayed with type=returned
    {_Connection, Session, LinkPair} = Init = init(Config),
    QQ = ?config(queue_name, Config),
    Addr = rabbitmq_amqp_address:queue(QQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QQ,
                #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>},
                                 <<"x-delayed-retry-type">> => {utf8, <<"returned">>},
                                 <<"x-delayed-retry-min">> => {ulong, 2000}}}),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Addr),
    wait_for_credit(Sender),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"t1">>, <<"m1">>)),
    ok = wait_for_accepts(1),
    ok = detach_link_sync(Sender),

    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, Addr, unsettled),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M1 = receive {amqp10_msg, Receiver, Msg1} -> Msg1
         after 5000 -> ct:fail({missing_msg, ?LINE})
         end,
    %% Return with delivery_failed=true - should NOT be delayed
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M1),
                                           amqp10_msg:delivery_id(M1),
                                           true,
                                           {modified, true, false, #{}}),
    %% Message should be immediately ready
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M2 = receive {amqp10_msg, Receiver, Msg2} -> Msg2
         after 1000 -> ct:fail({missing_msg, ?LINE})
         end,
    %% Now return with delivery_failed=false - should be delayed
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M2),
                                           amqp10_msg:delivery_id(M2),
                                           true,
                                           {modified, false, false, #{}}),
    %% Message should NOT be immediately available
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    receive {amqp10_msg, Receiver, _} ->
                ct:fail(message_should_be_delayed)
    after 500 -> ok
    end,
    ok = detach_link_sync(Receiver),
    ok = close(Init).

delayed_retry_backoff(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% Test that delay increases with delivery count (linear backoff)
    {_Connection, Session, LinkPair} = Init = init(Config),
    QQ = ?config(queue_name, Config),
    Addr = rabbitmq_amqp_address:queue(QQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QQ,
                #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>},
                                 <<"x-delayed-retry-type">> => {utf8, <<"all">>},
                                 <<"x-delayed-retry-min">> => {ulong, 1000},
                                 <<"x-delayed-retry-max">> => {ulong, 2500}}}),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Addr),
    wait_for_credit(Sender),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"t1">>, <<"m1">>)),
    ok = wait_for_accepts(1),
    ok = detach_link_sync(Sender),

    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, Addr, unsettled),
    %% First delivery - delivery_count=0, so delay = 1000 * 1 = 1000ms
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M1 = receive {amqp10_msg, Receiver, Msg1} -> Msg1
         after 5000 -> ct:fail({missing_msg, ?LINE})
         end,
    T1 = erlang:system_time(millisecond),
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M1),
                                           amqp10_msg:delivery_id(M1),
                                           true,
                                           {modified, true, false, #{}}),
    %% Wait for message to become ready (should be ~1000ms)
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M2 = receive {amqp10_msg, Receiver, Msg2} -> Msg2
         after 3000 -> ct:fail({missing_msg, ?LINE})
         end,
    T2 = erlang:system_time(millisecond),
    Delay1 = T2 - T1,
    %% Should be at least 900ms (allowing some timing slack)
    ?assert(Delay1 >= 900),
    %% Second return - delivery_count=1, so delay = 1000 * 2 = 2000ms
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M2),
                                           amqp10_msg:delivery_id(M2),
                                           true,
                                           {modified, true, false, #{}}),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M3 = receive {amqp10_msg, Receiver, Msg3} -> Msg3
         after 4000 -> ct:fail({missing_msg, ?LINE})
         end,
    T3 = erlang:system_time(millisecond),
    Delay2 = T3 - T2,
    %% Should be at least 1900ms
    ?assert(Delay2 >= 1900),
    %% Third return - delivery_count=2, so delay = 1000 * 3 = 3000ms, clamped to max 2500ms
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M3),
                                           amqp10_msg:delivery_id(M3),
                                           true,
                                           {modified, true, false, #{}}),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    _M4 = receive {amqp10_msg, Receiver, Msg4} -> Msg4
          after 5000 -> ct:fail({missing_msg, ?LINE})
          end,
    T4 = erlang:system_time(millisecond),
    Delay3 = T4 - T3,
    %% Should be clamped to max_delay (2500ms), so at least 2400ms but less than 2800ms
    ?assert(Delay3 >= 2400),
    ?assert(Delay3 < 2800),
    ok = detach_link_sync(Receiver),
    ok = close(Init).

delayed_retry_explicit_delivery_time(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% Test that x-opt-delivery-time annotation delays message regardless of config
    {_Connection, Session, LinkPair} = Init = init(Config),
    QQ = ?config(queue_name, Config),
    Addr = rabbitmq_amqp_address:queue(QQ),
    %% No delayed_retry config - disabled by default
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QQ,
                #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>}}}),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Addr),
    wait_for_credit(Sender),
    ok = amqp10_client:send_msg(Sender, amqp10_msg:new(<<"t1">>, <<"m1">>)),
    ok = wait_for_accepts(1),
    ok = detach_link_sync(Sender),

    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, Addr, unsettled),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    M1 = receive {amqp10_msg, Receiver, Msg1} -> Msg1
         after 5000 -> ct:fail({missing_msg, ?LINE})
         end,
    %% Return with x-opt-delivery-time 2 seconds in the future
    Now = erlang:system_time(millisecond),
    DeliveryTime = Now + 2000,
    ok = amqp10_client_session:disposition(Receiver,
                                           amqp10_msg:delivery_id(M1),
                                           amqp10_msg:delivery_id(M1),
                                           true,
                                           {modified, false, false,
                                            #{<<"x-opt-delivery-time">> => DeliveryTime}}),
    %% Message should NOT be immediately available
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    receive {amqp10_msg, Receiver, _} ->
                ct:fail(message_should_be_delayed)
    after 500 -> ok
    end,
    %% After delay, message should be available
    timer:sleep(2000),
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    receive {amqp10_msg, Receiver, _M2} -> ok
    after 1000 -> ct:fail({missing_msg, ?LINE})
    end,
    ok = detach_link_sync(Receiver),
    ok = close(Init).

delivery_time_on_publish(Config) ->
    check_quorum_queues_v9_compat(Config),
    %% Test that a message published with an x-opt-delivery-time annotation
    %% is not delivered before that time, even on its very first delivery.
    {_Connection, Session, LinkPair} = Init = init(Config),
    QQ = ?config(queue_name, Config),
    Addr = rabbitmq_amqp_address:queue(QQ),
    {ok, _} = rabbitmq_amqp_client:declare_queue(
                LinkPair, QQ,
                #{arguments => #{<<"x-queue-type">> => {utf8, <<"quorum">>}}}),
    {ok, Sender} = amqp10_client:attach_sender_link(Session, <<"sender">>, Addr),
    ok = wait_for_credit(Sender),

    Now = erlang:system_time(millisecond),
    DeliveryTime = Now + 5000,
    Msg = amqp10_msg:set_message_annotations(
            #{<<"x-opt-delivery-time">> => DeliveryTime},
            amqp10_msg:new(<<"t1">>, <<"m1">>)),
    ok = amqp10_client:send_msg(Sender, Msg),
    ok = wait_for_accepts(1),
    ok = detach_link_sync(Sender),

    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session, <<"receiver">>, Addr, unsettled),
    %% Message should NOT be delivered before its delivery time.
    ok = amqp10_client:flow_link_credit(Receiver, 1, never, false),
    receive {amqp10_msg, Receiver, _} ->
                ct:fail(message_should_be_delayed)
    after 1000 -> ok
    end,
    %% Once the delivery time has passed, the message should be delivered.
    receive {amqp10_msg, Receiver, _M1} -> ok
    after 5000 ->
              flush(1),
              ct:fail({missing_msg, ?LINE})
    end,
    ok = detach_link_sync(Receiver),
    ok = close(Init).

delivery_time_on_publish_amqpl(Config) ->
    check_quorum_queues_v9_compat(Config),
    %% Same as delivery_time_on_publish but for AMQP 0-9-1: a message
    %% published with an x-opt-delivery-time header is not delivered before
    %% that time, even on its very first delivery.
    [Server | _] = Servers = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>}])),

    Now = erlang:system_time(millisecond),
    DeliveryTime = Now + 5000,
    ok = amqp_channel:cast(
           Ch,
           #'basic.publish'{routing_key = QQ},
           #amqp_msg{props = #'P_basic'{
                                headers = [{<<"x-opt-delivery-time">>, long, DeliveryTime}],
                                delivery_mode = 2},
                     payload = <<"msg">>}),
    wait_for_messages_total(Servers, RaName, 1),
    %% Message should NOT be ready before its delivery time.
    consume_empty(Ch, QQ, false),
    %% Once the delivery time has passed, the message should be delivered.
    wait_for_messages_ready(Servers, RaName, 1),
    DeliveryTag = basic_get_tag(Ch, QQ, false),
    ok = amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag,
                                            multiple = false}),
    ok.

delayed_retry_counts_towards_limit(Config) ->
    check_quorum_queues_v8_compat(Config),
    %% Test that delayed messages count towards max-length limit.
    %% reject_publish allows one overshoot, so with max-length=2 we can have 3
    %% messages before rejection kicks in.
    [Server | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-delayed-retry-type">>, longstr, <<"all">>},
                                  {<<"x-delayed-retry-min">>, long, 10000},
                                  {<<"x-max-length">>, long, 2},
                                  {<<"x-overflow">>, longstr, <<"reject-publish">>}])),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    %% Publish first message
    ok = publish_confirm(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"1">>, <<"1">>, <<"0">>]]),
    %% Get and nack to put it in delayed state
    DeliveryTag1 = basic_get_tag(Ch, QQ, false),
    amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag1,
                                        multiple = false,
                                        requeue = true}),
    %% Message is delayed (not ready) but still counts towards limit
    wait_for_messages(Config, [[QQ, <<"1">>, <<"0">>, <<"0">>]]),
    %% Publish second message - should succeed (limit is 2)
    ok = publish_confirm(Ch, QQ),
    wait_for_messages(Config, [[QQ, <<"2">>, <<"1">>, <<"0">>]]),
    %% Publish third message - allowed due to overshoot
    ok = publish_confirm(Ch, QQ),
    %% Wait for the queue to process and send reject_publish notification
    wait_for_messages_total(Servers, RaName, 3),
    %% Fourth message should be rejected (limit exceeded + overshoot exhausted)
    fail = publish_confirm(Ch, QQ),
    ok.

delivery_time_counts_towards_limit(Config) ->
    check_quorum_queues_v9_compat(Config),
    %% Messages parked by x-opt-delivery-time count towards max-length, and
    %% drop-head can reach them. Before it could not, so an overshoot made up
    %% entirely of parked messages left apply/3 spinning and every member of
    %% the queue hung on the same command.
    [Server | _] = Servers =
        rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    Ch = rabbit_ct_client_helpers:open_channel(Config, Server),
    QQ = ?config(queue_name, Config),
    RaName = ra_name(QQ),
    ?assertEqual({'queue.declare_ok', QQ, 0, 0},
                 declare(Ch, QQ, [{<<"x-queue-type">>, longstr, <<"quorum">>},
                                  {<<"x-max-length">>, long, 1},
                                  {<<"x-overflow">>, longstr, <<"drop-head">>}])),

    DeliveryTime = erlang:system_time(millisecond) + 3_600_000,
    Publish = fun() ->
                      ok = amqp_channel:cast(
                             Ch,
                             #'basic.publish'{routing_key = QQ},
                             #amqp_msg{props = #'P_basic'{
                                                  headers =
                                                      [{<<"x-opt-delivery-time">>,
                                                        long, DeliveryTime}],
                                                  delivery_mode = 2},
                                       payload = <<"msg">>})
              end,
    [Publish() || _ <- lists:seq(1, 3)],
    %% The queue settles at the limit rather than hanging. This query goes
    %% through the Ra server process, so it also proves the machine is still
    %% applying commands.
    wait_for_messages_total(Servers, RaName, 1),
    %% None of them are ready, they are all parked until their delivery time
    consume_empty(Ch, QQ, false),
    ok.

%% Helper functions

publish_many(Ch, Queue, Count) ->
    [publish(Ch, Queue) || _ <- lists:seq(1, Count)].

publish(Ch, Queue) ->
    publish(Ch, Queue, <<"msg">>).

publish(Ch, Queue, Msg) ->
    ok = amqp_channel:cast(Ch,
                           #'basic.publish'{routing_key = Queue},
                           #amqp_msg{props   = #'P_basic'{delivery_mode = 2},
                                     payload = Msg}).

basic_get_tag(Ch, Queue, NoAck) ->
    {GetOk, _} = Reply = amqp_channel:call(Ch, #'basic.get'{queue = Queue,
                                                            no_ack = NoAck}),
    ?assertMatch({#'basic.get_ok'{}, #amqp_msg{payload = <<"msg">>}}, Reply),
    GetOk#'basic.get_ok'.delivery_tag.

consume_empty(Ch, Queue, NoAck) ->
    ?assertMatch(#'basic.get_empty'{},
                 amqp_channel:call(Ch, #'basic.get'{queue = Queue,
                                                    no_ack = NoAck})).

subscribe(Ch, Queue, NoAck) ->
    subscribe(Ch, Queue, NoAck, <<"ctag">>, []).


subscribe(Ch, Queue, NoAck, Tag, Args) ->
    subscribe(Ch, Queue, NoAck, Tag, Args, ?TIMEOUT).
subscribe(Ch, Queue, NoAck, Tag, Args, Timeout) ->
    amqp_channel:subscribe(Ch, #'basic.consume'{queue = Queue,
                                                no_ack = NoAck,
                                                arguments = Args,
                                                consumer_tag = Tag},
                           self()),
    receive
        #'basic.consume_ok'{consumer_tag = Tag} ->
             ok
    after Timeout ->
              flush(100),
              exit(subscribe_timeout)
    end.

qos(Ch, Prefetch, Global) ->
    ?assertMatch(#'basic.qos_ok'{},
                 amqp_channel:call(Ch, #'basic.qos'{global = Global,
                                                    prefetch_count = Prefetch})).

cancel(Ch) ->
    ?assertMatch(#'basic.cancel_ok'{consumer_tag = <<"ctag">>},
                 amqp_channel:call(Ch, #'basic.cancel'{consumer_tag = <<"ctag">>})).

receive_basic_deliver(Redelivered) ->
    receive
        {#'basic.deliver'{redelivered = R}, _} when R == Redelivered ->
            ok
    end.

nack(Ch, Multiple, Requeue) ->
    receive {#'basic.deliver'{delivery_tag = DeliveryTag}, #amqp_msg{}} ->
                amqp_channel:cast(Ch, #'basic.nack'{delivery_tag = DeliveryTag,
                                                    multiple     = Multiple,
                                                    requeue      = Requeue})
    after ?TIMEOUT ->
              flush(10),
              ct:fail("basic deliver timeout")
    end.

wait_for_cleanup(Server, Channel, Number) ->
    wait_for_cleanup(Server, Channel, Number, 120).

wait_for_cleanup(Server, Channel, Number, 0) ->
    ?assertEqual(length(rpc:call(Server, rabbit_channel, list_queue_states, [Channel])),
                Number);
wait_for_cleanup(Server, Channel, Number, N) ->
    case length(rpc:call(Server, rabbit_channel, list_queue_states, [Channel])) of
        Length when Number == Length ->
            ok;
        _ ->
            timer:sleep(250),
            wait_for_cleanup(Server, Channel, Number, N - 1)
    end.

force_leader_change([Server | _] = Servers, Q) ->
    RaName = ra_name(Q),
    {ok, _, {_, Leader}} = ra:members({RaName, Server}),
    [F1, _] = Servers -- [Leader],
    ok = rpc:call(F1, ra, trigger_election, [{RaName, F1}]),
    case ra:members({RaName, Leader}) of
        {ok, _, {_, Leader}} ->
            %% Leader has been re-elected
            force_leader_change(Servers, Q);
        {ok, _, _} ->
            %% Leader has changed
            ok
    end.

delete_queues() ->
    [rabbit_amqqueue:delete(Q, false, false, <<"dummy">>)
     || Q <- rabbit_amqqueue:list()].

stop_node(Config, Server) ->
    rabbit_ct_broker_helpers:stop_node(Config, Server).

get_message_bytes(Leader, QRes) ->
    case rpc:call(Leader, ets, lookup, [queue_metrics, QRes]) of
        [{QRes, Props, _}] ->
            {proplists:get_value(message_bytes, Props),
             proplists:get_value(message_bytes_ready, Props),
             proplists:get_value(message_bytes_unacknowledged, Props)};
        _ ->
            []
    end.

wait_for_consensus(Name, Config) ->
    Server = rabbit_ct_broker_helpers:get_node_config(Config, 0, nodename),
    RaName = ra_name(Name),
    {ok, _, _} = ra:members({RaName, Server}).

queue_names(Records) ->
    [begin
         #resource{name = Name} = amqqueue:get_name(Q),
         Name
     end || Q <- Records].

validate_queue(Ch, Queue, ExpectedMsgs) ->
    qos(Ch, length(ExpectedMsgs), false),
    subscribe(Ch, Queue, false),
    [receive
         {#'basic.deliver'{delivery_tag = DeliveryTag1,
                           redelivered = false},
          #amqp_msg{payload = ActualMsg}} ->
             ?assertEqual(Msg, ActualMsg),
             amqp_channel:cast(Ch, #'basic.ack'{delivery_tag = DeliveryTag1,
                                                multiple = false})
     after ?TIMEOUT ->
               flush(10),
               exit({validate_queue_timeout, Msg})
     end
     || Msg <- ExpectedMsgs],
    ok.

basic_get(_, _, _, 0) ->
    empty;
basic_get(Ch, Q, NoAck, Attempt) ->
    case amqp_channel:call(Ch, #'basic.get'{queue = Q, no_ack = NoAck}) of
        {#'basic.get_ok'{}, #amqp_msg{}} = R ->
            R;
        _ ->
            timer:sleep(100),
            basic_get(Ch, Q, NoAck, Attempt - 1)
    end.

check_quorum_queues_v8_compat(Config) ->
    check_quorum_queues_vn_compat(8, Config).

check_quorum_queues_v9_compat(Config) ->
    check_quorum_queues_vn_compat(9, Config).

check_quorum_queues_v10_compat(Config) ->
    check_quorum_queues_vn_compat(10, Config).

min_mac_version(Config) ->
    Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    MacVer = lists:min([V || {ok, V} <-
                             erpc:multicall(Nodes, rabbit_fifo, version, [])]),
    MacVer.

check_quorum_queues_vn_compat(Version, Config) ->
    case min_mac_version(Config) >= Version of
        true ->
            ok;
        false ->
            throw({skip, rabbit_misc:format(
                           "test will only work on QQ machine version >= ~b",
                           [Version])})
    end.

lists_interleave([], _List) ->
    [];
lists_interleave([Item | Items], List)
  when is_list(List) ->
    {Left, Right} = lists:split(2, List),
    Left ++ [Item | lists_interleave(Items, Right)].

publish_confirm_many(Ch, Queue, Count) ->
    lists:foreach(fun(_) -> publish_confirm(Ch, Queue) end, lists:seq(1, Count)).

consume_all(Ch, QQ) ->
    Consume = fun C(Acc) ->
        case amqp_channel:call(Ch, #'basic.get'{queue = QQ}) of
            {#'basic.get_ok'{}, Msg} ->
                C([Msg | Acc]);
            _ ->
                Acc
        end
    end,
    Consume([]).

ensure_qq_proc_dead(Config, Server, RaName) ->
    case rabbit_ct_broker_helpers:rpc(Config, Server, erlang, whereis, [RaName]) of
        undefined ->
            ok;
        Pid ->
            rabbit_ct_broker_helpers:rpc(Config, Server, erlang, exit, [Pid, kill]),
            %% Give some time for the supervisor to restart the process
            timer:sleep(500),
            ensure_qq_proc_dead(Config, Server, RaName)
    end.

lsof_rpc() ->
    Cmd = rabbit_misc:format(
            "lsof -p ~ts", [os:getpid()]),
    os:cmd(Cmd).

machine_overview(ServerId) when is_tuple(ServerId) ->
    case ra:member_overview(ServerId) of
        {ok, #{machine := Mac}, _} ->
            Mac;
        Err ->
            Err
    end.
