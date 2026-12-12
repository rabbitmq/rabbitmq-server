%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_qos0_relay_sup).
-behaviour(supervisor).

-include_lib("rabbit_common/include/rabbit.hrl").

-export([start_link/0]).
-export([init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Children = [#{id => {rabbit_mqtt_qos0_relay, I},
                  start => {rabbit_mqtt_qos0_relay, start_link, [I]},
                  restart => permanent,
                  shutdown => ?WORKER_WAIT,
                  type => worker}
                || I <- lists:seq(1, rabbit_mqtt_qos0_relay:pool_size())],
    {ok, {#{strategy => one_for_one,
            intensity => 10,
            period => 10}, Children}}.
