%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(rabbit_mqtt_sup_sup).
-behaviour(supervisor).

-include_lib("rabbit_common/include/rabbit.hrl").

-export([start_link/1, init/1]).

-spec start_link({[term()], [term()]}) -> supervisor:startlink_ret().
start_link(Listeners) ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, Listeners).

%% A restart of the retained store must not restart the listeners, which closes every connection.
init(Listeners) ->
    {ok, {#{strategy => one_for_one, intensity => 10, period => 10},
          [#{id => rabbit_mqtt_retainer_sup,
             start => {rabbit_mqtt_retainer_sup, start_link, []},
             restart => permanent,
             shutdown => ?SUPERVISOR_WAIT,
             type => supervisor},
           #{id => rabbit_mqtt_sup,
             start => {rabbit_mqtt_sup, start_link, [Listeners, []]},
             restart => permanent,
             shutdown => ?SUPERVISOR_WAIT,
             type => supervisor}]}}.
