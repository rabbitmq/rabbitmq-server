%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_qos0_sup).
-behaviour(supervisor).

-include_lib("rabbit_common/include/rabbit.hrl").

%% The registry receives the topic filters of the other nodes before queues
%% recover and listeners start. Otherwise publishers, and queues that dead
%% letter expired messages while they recover, miss their QoS 0 subscribers.
-rabbit_boot_step({?MODULE,
                   [{description, "MQTT QoS 0 subscription registry"},
                    {mfa, {?MODULE, start, []}},
                    {cleanup, {?MODULE, stop, []}},
                    {requires, core_initialized},
                    {enables, recovery}]}).

-export([start/0,
         stop/0,
         start_link/0]).
-export([init/1]).

-define(AWAIT_PEERS_TIMEOUT, 15_000).

-spec start() -> ok | {error, term()}.
start() ->
    ok = rabbit_mqtt_qos0_metrics:init(),
    Spec = #{id => ?MODULE,
             start => {?MODULE, start_link, []},
             restart => transient,
             shutdown => infinity,
             type => supervisor},
    case supervisor:start_child(rabbit_sup, Spec) of
        {ok, _} ->
            rabbit_mqtt_qos0_registry:await_peers(?AWAIT_PEERS_TIMEOUT);
        {error, {already_started, _}} ->
            ok;
        {error, _} = Err ->
            Err
    end.

-spec stop() -> ok.
stop() ->
    ok = rabbit_exchange_type_topic:clear_route_extension(),
    case rabbit_sup:stop_child(?MODULE) of
        ok -> rabbit_mqtt_qos0_metrics:reset_subscriptions();
        {error, not_found} -> ok
    end.

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

%% Relay processes only read the registry's named tables, so a crash of either
%% doesn't need to restart the other. A registry restart closes the connections
%% of all its subscribers.
init([]) ->
    {ok,
     {#{strategy => one_for_one,
        intensity => 10,
        period => 10},
      [#{id => rabbit_mqtt_qos0_relay_sup,
         start => {rabbit_mqtt_qos0_relay_sup, start_link, []},
         restart => permanent,
         shutdown => ?SUPERVISOR_WAIT,
         type => supervisor},
       #{id => rabbit_mqtt_qos0_registry,
         start => {rabbit_mqtt_qos0_registry, start_link, []},
         restart => permanent,
         shutdown => ?WORKER_WAIT,
         type => worker}]}}.
