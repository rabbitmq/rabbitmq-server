%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Common Test cases for the `rabbit_mqtt_retained_msg_store` behaviour. A suite
%% includes this file and runs the groups against a broker configured with the
%% backend under test. It sets `retained_store_wildcard_replay` to whether
%% the backend exports `match/4`, and `retained_store_page_limit` to a fun that sets the
%% backend's page size, or `undefined`. Each case starts from a store emptied with
%% `purge/1`.
%%
%% Backends outside this repository include this file, so the cases use only MQTT
%% clients, configuration and the plugin's public functions.

-include_lib("eunit/include/eunit.hrl").

-define(CONTRACT_VHOST, <<"/">>).
-define(CONTRACT_RPC_TIMEOUT, 60_000).
-define(CONTRACT_DELIVERY_TIMEOUT_MS, 10_000).
%% Not matched by any filter that a case subscribes to.
-define(CONTRACT_FENCE, <<"$contract/fence">>).

contract_groups() ->
    [{exact, [], [wildcard_replay_follows_the_matching_callback,
                  an_exact_filter_is_served,
                  a_retained_message_is_replaced,
                  an_empty_payload_clears_a_retained_message,
                  clearing_an_absent_topic_is_acknowledged,
                  pipelined_writes_keep_their_order,
                  message_properties_are_preserved,
                  an_expired_message_is_not_served,
                  vhosts_are_isolated,
                  purge_removes_every_retained_message,
                  purge_releases_the_entry_quota,
                  an_entry_quota_refuses_only_new_topics,
                  a_byte_quota_counts_message_properties,
                  a_byte_quota_of_zero_refuses_every_message]},
     {wildcard_replay, [], [hash_matches_its_parent_topic,
                            hash_skips_payload_less_intermediates,
                            hash_matches_every_depth,
                            plus_matches_exactly_one_level,
                            plus_matches_through_a_payload_less_level,
                            empty_levels_match,
                            dollar_topics_are_hidden_from_wildcards,
                            star_matches_as_plus_does,
                            an_expired_message_is_not_in_a_matched_set,
                            pipelined_writes_are_matched,
                            vhosts_are_isolated_in_matches,
                            replay_spans_pages]},
     {no_wildcard_replay, [], [a_wildcard_filter_replays_nothing]},
     {write_timeout, [], [a_timed_out_write_cannot_replace_a_newer_write]},
     {restart, [], [retained_messages_survive_a_restart,
                    message_expiry_continues_across_a_restart]},
     {vhost_deletion, [], [a_recreated_vhost_starts_empty]}].

contract_wildcard_group(true) -> {group, wildcard_replay};
contract_wildcard_group(false) -> {group, no_wildcard_replay}.

contract_init_per_testcase(Config) ->
    ok = purge(Config, ?CONTRACT_VHOST),
    Config.

%% -------------------------------------------------------------------
%% Exact filters
%% -------------------------------------------------------------------

wildcard_replay_follows_the_matching_callback(Config) ->
    ?assertEqual(rabbit_ct_helpers:get_config(Config, retained_store_wildcard_replay),
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_mqtt_retained_msg_store,
                                              wildcard_replay, [], ?CONTRACT_RPC_TIMEOUT)).

an_exact_filter_is_served(Config) ->
    retain(Config, <<"a/b">>, <<"m1">>),
    assert_served(Config, <<"a/b">>, [{<<"a/b">>, <<"m1">>}]),
    assert_served(Config, <<"a/c">>, []),
    assert_served(Config, <<"a">>, []).

a_retained_message_is_replaced(Config) ->
    retain(Config, <<"t">>, <<"m1">>),
    retain(Config, <<"t">>, <<"m2">>),
    assert_served(Config, <<"t">>, [{<<"t">>, <<"m2">>}]).

%% The backend holds the old storage command through its timeout and returns a
%% function that attempts to apply it and waits for the result.
a_timed_out_write_cannot_replace_a_newer_write(Config) ->
    Topic = <<"late-write">>,
    retain(Config, Topic, <<"initial">>),
    Delay = rabbit_ct_helpers:get_config(Config, retained_store_delay_write),
    ApplyLate = Delay(Config, fun() ->
        ?assertEqual(implementation_specific_error, publish(Config, Topic, <<"old">>, #{}, []))
    end),
    retain(Config, Topic, <<"new">>),
    ApplyLate(),
    assert_served(Config, Topic, [{Topic, <<"new">>}]).

hold_store_call(Config, Mod, Func, Pattern, Publish) ->
    Rpc = fun(F, Args) -> rabbit_ct_broker_helpers:rpc(Config, 0, meck, F, Args) end,
    ok = Rpc(new, [Mod, [passthrough, no_link]]),
    try
        Clauses = [{Pattern, ok}, {lists:duplicate(length(Pattern), '_'), meck:passthrough()}],
        ok = Rpc(expect, [Mod, Func, Clauses]),
        Publish(),
        [Rpc(capture, [first, Mod, Func, Pattern, N]) || N <- lists:seq(1, length(Pattern))]
    after ok = Rpc(unload, [Mod]) end.

an_empty_payload_clears_a_retained_message(Config) ->
    retain(Config, <<"t">>, <<"m1">>),
    retain(Config, <<"t">>, <<>>),
    assert_served(Config, <<"t">>, []).

clearing_an_absent_topic_is_acknowledged(Config) ->
    retain(Config, <<"never/retained">>, <<>>),
    assert_served(Config, <<"never/retained">>, []).

pipelined_writes_keep_their_order(Config) ->
    C = connect_client(Config),
    try
        ok = util:publish_retained_burst(C, [{<<"ordered">>, integer_to_binary(I)} || I <- lists:seq(1, 100)]),
        assert_served(Config, <<"ordered">>, [{<<"ordered">>, <<"100">>}]),
        ok = util:publish_retained_burst(C, [{<<"ordered">>, <<>>}, {<<"absent">>, <<>>}]),
        assert_served(Config, <<"ordered">>, [])
    after emqtt:disconnect(C) end.

message_properties_are_preserved(Config) ->
    Props = #{'Content-Type' => <<"text/plain">>,
              'Correlation-Data' => <<"correlation">>,
              'Response-Topic' => <<"response">>,
              'User-Property' => [{<<"k1">>, <<"v1">>}, {<<"k2">>, <<"v2">>}]},
    retain(Config, <<"props">>, <<"m1">>, Props),
    C = connect_client(Config),
    try
        {ok, _, [1]} = emqtt:subscribe(C, <<"props">>, qos1),
        receive
            {publish, #{client_pid := C, topic := <<"props">>, payload := <<"m1">>,
                        retain := true, properties := Received}} ->
                ?assertEqual(Props, maps:with(maps:keys(Props), Received))
        after ?CONTRACT_DELIVERY_TIMEOUT_MS -> ct:fail(retained_message_not_served)
        end
    after emqtt:disconnect(C) end.

an_expired_message_is_not_served(Config) ->
    retain(Config, <<"expiring">>, <<"m1">>, #{'Message-Expiry-Interval' => 1}),
    retain(Config, <<"lasting">>, <<"m2">>, #{'Message-Expiry-Interval' => 3600}),
    rabbit_ct_helpers:eventually(?_assertEqual([], served(Config, <<"expiring">>)), 500, 20),
    assert_served(Config, <<"lasting">>, [{<<"lasting">>, <<"m2">>}]).

vhosts_are_isolated(Config) ->
    with_vhost(Config, <<"contract-isolated">>, fun(Options) ->
        retain(Config, <<"shared">>, <<"default">>),
        retain(Config, <<"shared">>, <<"other">>, #{}, Options),
        retain(Config, <<"other-only">>, <<"other">>, #{}, Options),
        assert_served(Config, <<"shared">>, [{<<"shared">>, <<"default">>}]),
        assert_served(Config, <<"other-only">>, []),
        assert_served(Config, <<"shared">>, [{<<"shared">>, <<"other">>}], Options)
    end).

purge_removes_every_retained_message(Config) ->
    Topics = [<<"a">>, <<"a/b">>, <<"$SYS/a">>, <<"/">>],
    with_vhost(Config, <<"contract-purge">>, fun(Options) ->
        [retain(Config, T, <<"m">>) || T <- Topics],
        retain(Config, <<"a">>, <<"other">>, #{}, Options),
        ok = purge(Config, ?CONTRACT_VHOST),
        [assert_served(Config, T, []) || T <- Topics],
        assert_served(Config, <<"a">>, [{<<"a">>, <<"other">>}], Options),
        retain(Config, <<"a">>, <<"after">>),
        assert_served(Config, <<"a">>, [{<<"a">>, <<"after">>}])
    end).

%% Including entries that have expired but may still be stored. Usage can lag a
%% purge, so the writes after it are retried.
purge_releases_the_entry_quota(Config) ->
    VHost = <<"contract-purge-quota">>,
    with_quota(Config, retained_message_store_max_messages, 2, fun() ->
        with_vhost(Config, VHost, fun(Options) ->
            retain(Config, <<"a">>, <<"m">>, #{}, Options),
            retain(Config, <<"b">>, <<"m">>, #{}, Options),
            ?assertEqual(quota_exceeded, publish(Config, <<"c">>, <<"m">>, #{}, Options)),
            retain(Config, <<"b">>, <<"m">>, #{'Message-Expiry-Interval' => 1}, Options),
            timer:sleep(1500),
            ok = purge(Config, VHost),
            rabbit_ct_helpers:eventually(
              ?_assertEqual(success, publish(Config, <<"x">>, <<"m">>, #{}, Options)), 200, 50),
            rabbit_ct_helpers:eventually(
              ?_assertEqual(success, publish(Config, <<"y">>, <<"m">>, #{}, Options)), 200, 50),
            ?assertEqual(quota_exceeded, publish(Config, <<"z">>, <<"m">>, #{}, Options))
        end)
    end).

%% The fence takes the first entry, and is only replaced afterwards.
an_entry_quota_refuses_only_new_topics(Config) ->
    with_quota(Config, retained_message_store_max_messages, 3, fun() ->
        with_vhost(Config, <<"contract-entry-quota">>, fun(Options) ->
            assert_served(Config, <<"a">>, [], Options),
            retain(Config, <<"a">>, <<"m1">>, #{}, Options),
            retain(Config, <<"b">>, <<"m2">>, #{}, Options),
            ?assertEqual(quota_exceeded, publish(Config, <<"c">>, <<"m3">>, #{}, Options)),
            retain(Config, <<"a">>, <<"m1b">>, #{}, Options),
            assert_served(Config, <<"a">>, [{<<"a">>, <<"m1b">>}], Options),
            assert_served(Config, <<"b">>, [{<<"b">>, <<"m2">>}], Options),
            assert_served(Config, <<"c">>, [], Options)
        end)
    end).

%% Backends measure their usage differently, so the quota is large compared with an
%% empty store and small compared with the properties.
a_byte_quota_counts_message_properties(Config) ->
    with_quota(Config, retained_message_store_max_size_bytes, 10_000, fun() ->
        with_vhost(Config, <<"contract-byte-quota">>, fun(Options) ->
            Large = #{'Correlation-Data' => binary:copy(<<"c">>, 20_000)},
            ?assertEqual(quota_exceeded, publish(Config, <<"large">>, <<"m1">>, Large, Options)),
            assert_served(Config, <<"large">>, [], Options),
            retain(Config, <<"small">>, <<"m2">>, #{}, Options),
            assert_served(Config, <<"small">>, [{<<"small">>, <<"m2">>}], Options)
        end)
    end).

a_byte_quota_of_zero_refuses_every_message(Config) ->
    with_quota(Config, retained_message_store_max_size_bytes, 0, fun() ->
        with_vhost(Config, <<"contract-zero-byte-quota">>, fun(Options) ->
            ?assertEqual(quota_exceeded, publish(Config, <<"t">>, <<"m1">>, #{}, Options))
        end)
    end).

%% -------------------------------------------------------------------
%% Wildcard filters
%% -------------------------------------------------------------------

hash_matches_its_parent_topic(Config) ->
    retain(Config, <<"sport">>, <<"m0">>),
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    retain(Config, <<"sport/tennis/player1">>, <<"m2">>),
    assert_served(Config, <<"sport/#">>, [{<<"sport">>, <<"m0">>},
                                         {<<"sport/tennis">>, <<"m1">>},
                                         {<<"sport/tennis/player1">>, <<"m2">>}]).

%% A tree backend creates levels above a deep topic that hold no message. A match
%% on one would deliver an empty retained message.
hash_skips_payload_less_intermediates(Config) ->
    retain(Config, <<"sport/tennis/player1">>, <<"m1">>),
    assert_served(Config, <<"sport/#">>, [{<<"sport/tennis/player1">>, <<"m1">>}]),
    assert_served(Config, <<"#">>, [{<<"sport/tennis/player1">>, <<"m1">>}]),
    assert_served(Config, <<"nothing/#">>, []).

hash_matches_every_depth(Config) ->
    retain(Config, <<"a/b">>, <<"m1">>),
    retain(Config, <<"a/b/c/d/e">>, <<"m2">>),
    assert_served(Config, <<"a/#">>, [{<<"a/b">>, <<"m1">>}, {<<"a/b/c/d/e">>, <<"m2">>}]).

plus_matches_exactly_one_level(Config) ->
    retain(Config, <<"sport">>, <<"m0">>),
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    retain(Config, <<"sport/football">>, <<"m2">>),
    retain(Config, <<"sport/tennis/player1">>, <<"m3">>),
    assert_served(Config, <<"sport/+">>, [{<<"sport/football">>, <<"m2">>},
                                         {<<"sport/tennis">>, <<"m1">>}]).

plus_matches_through_a_payload_less_level(Config) ->
    retain(Config, <<"sport/tennis/player1">>, <<"m1">>),
    retain(Config, <<"sport/football/player1">>, <<"m2">>),
    assert_served(Config, <<"sport/+/player1">>, [{<<"sport/football/player1">>, <<"m2">>},
                                                 {<<"sport/tennis/player1">>, <<"m1">>}]).

empty_levels_match(Config) ->
    retain(Config, <<"sport//tennis">>, <<"m1">>),
    [assert_served(Config, F, [{<<"sport//tennis">>, <<"m1">>}])
     || F <- [<<"sport/+/tennis">>, <<"sport/#">>, <<"sport//+">>]].

%% [MQTT-4.7.2-1]: filters starting with a wildcard do not match topics starting
%% with `$`. A filter that names the level does. With one message per page, the
%% `$` topics fill pages of their own before the match.
dollar_topics_are_hidden_from_wildcards(Config) ->
    with_page_limit(Config, 1, fun() ->
        retain(Config, <<"$SYS/broker/load">>, <<"m0">>),
        retain(Config, <<"$SYS/broker/uptime">>, <<"m1">>),
        retain(Config, <<"sport">>, <<"m2">>),
        assert_served(Config, <<"#">>, [{<<"sport">>, <<"m2">>}]),
        assert_served(Config, <<"+">>, [{<<"sport">>, <<"m2">>}]),
        assert_served(Config, <<"+/broker/uptime">>, []),
        [assert_served(Config, F, [{<<"$SYS/broker/uptime">>, <<"m1">>}])
         || F <- [<<"$SYS/+/uptime">>, <<"$SYS/broker/uptime">>]],
        assert_served(Config, <<"$SYS/#">>, [{<<"$SYS/broker/load">>, <<"m0">>},
                                            {<<"$SYS/broker/uptime">>, <<"m1">>}])
    end).

%% The plugin rewrites `*` in a filter to `+`, as the topic exchange reads it.
star_matches_as_plus_does(Config) ->
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    retain(Config, <<"sport/tennis/player1">>, <<"m2">>),
    assert_served(Config, <<"sport/*">>, [{<<"sport/tennis">>, <<"m1">>}]).

an_expired_message_is_not_in_a_matched_set(Config) ->
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    retain(Config, <<"sport/football">>, <<"m2">>, #{'Message-Expiry-Interval' => 1}),
    rabbit_ct_helpers:eventually(
      ?_assertEqual([{<<"sport/tennis">>, <<"m1">>}], served(Config, <<"sport/+">>)), 500, 20).

pipelined_writes_are_matched(Config) ->
    C = connect_client(Config),
    try
        Entries = [{<<"batch/", (integer_to_binary(I))/binary>>, integer_to_binary(I)} || I <- lists:seq(1, 100)],
        ok = util:publish_retained_burst(C, Entries),
        assert_served(Config, <<"batch/#">>, Entries),
        ok = util:publish_retained_burst(C, [{<<"batch">>, <<"parent">>}]),
        ok = util:publish_retained_burst(C, [{<<"batch">>, <<>>}]),
        assert_served(Config, <<"batch/#">>, Entries)
    after emqtt:disconnect(C) end.

vhosts_are_isolated_in_matches(Config) ->
    with_vhost(Config, <<"contract-isolated">>, fun(Options) ->
        retain(Config, <<"sport/tennis">>, <<"default">>),
        retain(Config, <<"sport/football">>, <<"other">>, #{}, Options),
        assert_served(Config, <<"sport/#">>, [{<<"sport/tennis">>, <<"default">>}]),
        assert_served(Config, <<"sport/#">>, [{<<"sport/football">>, <<"other">>}], Options)
    end).

replay_spans_pages(Config) ->
    case rabbit_ct_helpers:get_config(Config, retained_store_page_limit) of
        undefined ->
            {skip, no_page_limit};
        _ ->
            with_page_limit(Config, 2, fun() ->
                Entries = [{<<"t/", (integer_to_binary(N))/binary>>, integer_to_binary(N)}
                           || N <- lists:seq(1, 5)],
                [retain(Config, T, P) || {T, P} <- Entries],
                [assert_served(Config, F, Entries) || F <- [<<"t/+">>, <<"t/#">>, <<"#">>]],
                assert_served(Config, <<"t/1">>, [{<<"t/1">>, <<"1">>}])
            end)
    end.

a_wildcard_filter_replays_nothing(Config) ->
    retain(Config, <<"sport/tennis">>, <<"m1">>),
    assert_served(Config, <<"sport/#">>, []),
    assert_served(Config, <<"sport/+">>, []),
    assert_served(Config, <<"sport/tennis">>, [{<<"sport/tennis">>, <<"m1">>}]).

%% -------------------------------------------------------------------
%% Restarts and vhost deletion
%% -------------------------------------------------------------------

retained_messages_survive_a_restart(Config) ->
    retain(Config, <<"restart/a">>, <<"m1">>, #{'Content-Type' => <<"text/plain">>}),
    retain(Config, <<"restart/b">>, <<"m2">>, #{'Message-Expiry-Interval' => 3600}),
    retain(Config, <<"restart/cleared">>, <<"m3">>),
    retain(Config, <<"restart/cleared">>, <<>>),
    ok = rabbit_ct_broker_helpers:restart_node(Config, 0),
    rabbit_ct_helpers:eventually(
      ?_assertEqual([{<<"restart/a">>, <<"m1">>}], served(Config, <<"restart/a">>)), 500, 60),
    assert_served(Config, <<"restart/b">>, [{<<"restart/b">>, <<"m2">>}]),
    assert_served(Config, <<"restart/cleared">>, []).

%% A message that expires during the restart or after it is not served, and the
%% interval of a served message counts the time the node was down.
message_expiry_continues_across_a_restart(Config) ->
    Start = os:system_time(second),
    retain(Config, <<"expiry/during">>, <<"m1">>, #{'Message-Expiry-Interval' => 1}),
    retain(Config, <<"expiry/after">>, <<"m2">>, #{'Message-Expiry-Interval' => 15}),
    retain(Config, <<"expiry/lasting">>, <<"m3">>, #{'Message-Expiry-Interval' => 3600}),
    ok = rabbit_ct_broker_helpers:restart_node(Config, 0),
    rabbit_ct_helpers:eventually(
      ?_assertEqual([], served(Config, <<"expiry/during">>)), 500, 60),
    C = connect_client(Config),
    try
        {ok, _, [1]} = emqtt:subscribe(C, <<"expiry/lasting">>, qos1),
        receive
            {publish, #{client_pid := C, payload := <<"m3">>,
                        properties := #{'Message-Expiry-Interval' := Interval}}} ->
                util:assert_message_expiry_interval(3600 - (os:system_time(second) - Start), Interval)
        after ?CONTRACT_DELIVERY_TIMEOUT_MS -> ct:fail(retained_message_not_served)
        end
    after emqtt:disconnect(C) end,
    rabbit_ct_helpers:eventually(
      ?_assertEqual([], served(Config, <<"expiry/after">>)), 1000, 30).

a_recreated_vhost_starts_empty(Config) ->
    VHost = <<"contract-deleted">>,
    Topics = [<<"deleted/a">>, <<"deleted/a/b">>, <<"$SYS/deleted">>, <<"/">>],
    retain(Config, <<"deleted/a">>, <<"default">>),
    with_vhost(Config, VHost, fun(Options) ->
        [retain(Config, T, <<"old">>, #{}, Options) || T <- Topics],
        C = connect_client(Config, Options),
        unlink(C),
        Monitor = monitor(process, C),
        ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost),
        receive {'DOWN', Monitor, process, C, _} -> ok
        after ?CONTRACT_DELIVERY_TIMEOUT_MS -> ct:fail(deleted_vhost_connection_still_alive)
        end,
        await_retainers_deleted(Config, VHost),
        ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
        ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
        rabbit_ct_helpers:eventually(
          ?_assertEqual([], lists:append([served(Config, T, Options) || T <- Topics])), 500, 20),
        retain(Config, <<"deleted/new">>, <<"new">>, #{}, Options),
        assert_served(Config, <<"deleted/new">>, [{<<"deleted/new">>, <<"new">>}], Options)
    end),
    assert_served(Config, <<"deleted/a">>, [{<<"deleted/a">>, <<"default">>}]).

%% -------------------------------------------------------------------
%% Helpers
%% -------------------------------------------------------------------

retain(Config, Topic, Payload) ->
    retain(Config, Topic, Payload, #{}).

retain(Config, Topic, Payload, Props) ->
    retain(Config, Topic, Payload, Props, []).

retain(Config, Topic, Payload, Props, Options) ->
    ?assertEqual(success, publish(Config, Topic, Payload, Props, Options)).

%% The reason code name of a retained QoS 1 publish. Success with no matching
%% subscribers is a success.
publish(Config, Topic, Payload, Props, Options) ->
    C = connect_client(Config, Options),
    try
        {ok, #{reason_code_name := Name}} =
            emqtt:publish(C, Topic, Props, Payload, [{retain, true}, {qos, 1}]),
        case Name of
            no_matching_subscribers -> success;
            _ -> Name
        end
    after ok = emqtt:disconnect(C)
    end.

assert_served(Config, Filter, Expected) ->
    assert_served(Config, Filter, Expected, []).

assert_served(Config, Filter, Expected, Options) ->
    ?assertEqual(lists:sort(Expected), served(Config, Filter, Options)).

served(Config, Filter) ->
    served(Config, Filter, []).

%% The sorted topics and payloads served for a filter. A connection replays its
%% subscriptions one after another through the same queue, so once the fence
%% subscribed after the filter has been delivered, the filter's replay is complete.
%% The fence subscription's identifier tells the fence from a match of the filter.
%% A later publish routed to the queue while it is deleted can be rejected, so the
%% bindings are removed first.
served(Config, Filter, Options) ->
    Fence = integer_to_binary(erlang:unique_integer([positive])),
    retain(Config, ?CONTRACT_FENCE, Fence, #{}, Options),
    C = connect_client(Config, Options),
    try
        {ok, _, [1]} = emqtt:subscribe(C, Filter, qos1),
        {ok, _, [1]} = emqtt:subscribe(C, #{'Subscription-Identifier' => 1}, [{?CONTRACT_FENCE, [{qos, 1}]}]),
        Served = lists:sort(collect(C, Fence, [])),
        {ok, _, _} = emqtt:unsubscribe(C, [Filter, ?CONTRACT_FENCE]),
        Served
    after emqtt:disconnect(C) end.

collect(C, Fence, Acc) ->
    receive
        {publish, #{client_pid := C, payload := Fence,
                    properties := #{'Subscription-Identifier' := 1}}} ->
            Acc;
        {publish, #{client_pid := C, topic := Topic, payload := Payload}} ->
            collect(C, Fence, [{Topic, Payload} | Acc])
    after ?CONTRACT_DELIVERY_TIMEOUT_MS ->
        ct:fail({fence_not_delivered, lists:reverse(Acc)})
    end.

purge(Config, VHost) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_mqtt_retainer, purge, [VHost], ?CONTRACT_RPC_TIMEOUT).

connect_client(Config) ->
    connect_client(Config, []).

connect_client(Config, Options) ->
    Id = <<"contract-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    util:connect(Id, Config, Options).

%% Vhost deletion stops the retainers and deletes the store asynchronously.
await_retainers_deleted(Config, VHost) ->
    [ok = rabbit_ct_helpers:await_condition(
            fun() ->
                    not lists:keymember(VHost, 1, rabbit_ct_broker_helpers:rpc(
                                                    Config, Node, supervisor, which_children,
                                                    [rabbit_mqtt_retainer_sup]))
            end, 30_000)
     || Node <- rabbit_ct_broker_helpers:get_node_configs(Config, nodename)],
    ok.

with_vhost(Config, VHost, Fun) ->
    ok = rabbit_ct_broker_helpers:add_vhost(Config, VHost),
    try
        ok = rabbit_ct_broker_helpers:set_full_permissions(Config, <<"guest">>, VHost),
        Fun([{username, <<VHost/binary, ":guest">>}, {password, <<"guest">>}])
    after
        ok = rabbit_ct_broker_helpers:delete_vhost(Config, VHost)
    end.

with_page_limit(Config, Limit, Fun) ->
    case rabbit_ct_helpers:get_config(Config, retained_store_page_limit) of
        undefined ->
            Fun();
        SetPageLimit ->
            ok = SetPageLimit(Config, Limit),
            try Fun() after ok = SetPageLimit(Config, undefined) end
    end.

%% A retainer reads the limit when it starts, so this applies to vhosts whose
%% retainer starts within `Fun`.
with_quota(Config, Key, Max, Fun) ->
    Rpc = fun(F, A) -> rabbit_ct_broker_helpers:rpc(Config, 0, application, F, A) end,
    Previous = Rpc(get_env, [rabbitmq_mqtt, Key]),
    ok = Rpc(set_env, [rabbitmq_mqtt, Key, Max]),
    try Fun()
    after
        ok = case Previous of
                 undefined -> Rpc(unset_env, [rabbitmq_mqtt, Key]);
                 {ok, Value} -> Rpc(set_env, [rabbitmq_mqtt, Key, Value])
             end
    end.
