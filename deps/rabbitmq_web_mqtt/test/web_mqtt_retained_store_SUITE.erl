%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(web_mqtt_retained_store_SUITE).
-compile([export_all, nowarn_export_all]).

all() -> retained_store_SUITE:all().
groups() -> retained_store_SUITE:groups().
suite() -> retained_store_SUITE:suite().

init_per_suite(Config) ->
    retained_store_SUITE:init_per_suite([{websocket, true} | Config]).

end_per_suite(Config) -> retained_store_SUITE:end_per_suite(Config).
init_per_group(Group, Config) -> retained_store_SUITE:init_per_group(Group, Config).
end_per_group(Group, Config) -> retained_store_SUITE:end_per_group(Group, Config).
init_per_testcase(Testcase, Config) -> retained_store_SUITE:init_per_testcase(Testcase, Config).
end_per_testcase(Testcase, Config) -> retained_store_SUITE:end_per_testcase(Testcase, Config).


pipelined_retained_writes(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
concurrent_retained_publishers(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
qos0_retained_publishes_resume_after_credit(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
unfinished_retained_writes_pause_the_connection(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retainer_exit_fails_pending_retained_writes(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retainer_exit_during_replay_disconnects(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).

expired_after_slow_write(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retained_will_expiry(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retained_will_is_routed_without_a_retainer(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
puback_waits_for_retention(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
puback_waits_for_retention_with_subscribers(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
puback_waits_for_retained_deletion(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retention_failure_does_not_ack(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retained_deletion_failure_does_not_ack(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
acknowledged_zero_expiry_clears_retention(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retain_flag_is_set_when_retain_as_published_is_off(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
subscription_identifier_is_sent(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
message_expiry_interval_is_decremented_once(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
receive_maximum_is_not_exceeded(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
an_unacknowledged_retained_message_is_redelivered(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
qos_is_the_minimum_of_message_and_subscription(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
overlapping_filters_are_served_separately(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
exact_lookup_failure_disconnects(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
match_failure_disconnects(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
match_failure_keeps_a_qos0_subscription(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
match_exception_disconnects(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
resubscribe_with_different_qos_replays_every_page(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
a_later_page_failure_disconnects(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
replay_pauses_for_resource_alarms(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
unsubscribe_cancels_a_paused_traversal(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
resubscribe_with_the_same_options_restarts_replay(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
replay_metrics(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
default_replay_limit_and_infinity(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
replay_limit_is_per_filter_across_pages(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
zero_replay_limit_preserves_live_subscriptions(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
qos1_replay_does_not_wait_for_acknowledgements(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
live_backlog_does_not_block_replay(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
classic_queue_priorities_are_declared(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
replayed_messages_overtake_queued_live_messages(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
qos1_replay_survives_queued_expiry(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
oversized_replay_messages_do_not_stall(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
qos0_replay_releases_credit(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
rejected_replay_messages_do_not_stall(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
replay_queue_delivery_failure(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
replay_queue_missing(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).

slow_page_does_not_block_unsubscribe(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
disconnect_cancels_a_slow_page(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
resubscribe_cancels_a_slow_page(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).

subscribe_after_retainer_restart(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
store_start_failure_does_not_refuse_connect(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
store_start_failure_disconnects_replay(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
store_start_failure_keeps_a_qos0_subscription(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
store_start_failure_fails_retained_publishes(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
requests_wait_for_the_next_store_start(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
store_start_is_retried_by_the_retainer(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
retained_supervisor_restart_keeps_connections(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).

legacy_backend_skips_wildcard_replay(Config) -> retained_store_SUITE:?FUNCTION_NAME(Config).
