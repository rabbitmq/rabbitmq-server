%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_qos0_metrics).

-include_lib("rabbit/include/rabbit_global_counters.hrl").
-include("rabbit_mqtt.hrl").

-export([init/0,
         relay_received/0,
         relay_dropped/1,
         add_subscriptions/1,
         reset_subscriptions/0]).

-compile({inline, [fetch/1]}).

-define(RECEIVED, 1).
-define(SUBSCRIPTIONS, 2).
-define(DROPPED, 1).

-spec init() -> ok.
init() ->
    ok = rabbit_global_counters:init(#{queue_type => ?QUEUE_TYPE_QOS_0,
                                       dead_letter_strategy => disabled},
                                     [?MESSAGES_DEAD_LETTERED_MAXLEN_COUNTER]),
    Labels = #{queue_type => ?QUEUE_TYPE_QOS_0},
    new(all, Labels,
        [{mqtt_qos0_relay_messages_received_total, ?RECEIVED, counter,
          "Total number of QoS 0 messages that relay processes received from other nodes"},
         {mqtt_qos0_subscriptions, ?SUBSCRIPTIONS, gauge,
          "Current number of QoS 0 subscriptions of sessions with a Session Expiry Interval of 0"}]),
    [new(Reason, Labels#{reason => Reason},
         [{mqtt_qos0_relay_messages_dropped_total, ?DROPPED, counter,
           "Total number of QoS 0 messages that overloaded relay processes dropped"}])
     || Reason <- [fair, hard_limit]],
    ok.

-spec relay_received() -> ok.
relay_received() ->
    counters:add(fetch(all), ?RECEIVED, 1).

-spec relay_dropped(fair | hard_limit) -> ok.
relay_dropped(Reason) ->
    counters:add(fetch(Reason), ?DROPPED, 1).

-spec add_subscriptions(integer()) -> ok.
add_subscriptions(N) ->
    counters:add(fetch(all), ?SUBSCRIPTIONS, N).

-spec reset_subscriptions() -> ok.
reset_subscriptions() ->
    counters:put(fetch(all), ?SUBSCRIPTIONS, 0).

%% The counters outlive a restart of the plugin, so that the counts don't go
%% backwards.
new(Key, Labels, Fields) ->
    case persistent_term:get({?MODULE, Key}, undefined) of
        undefined ->
            persistent_term:put({?MODULE, Key}, rabbit_global_counters:new(Labels, Fields));
        _ ->
            ok
    end.

fetch(Key) ->
    persistent_term:get({?MODULE, Key}).
