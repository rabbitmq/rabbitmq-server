%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(rabbit_mqtt_prometheus_app).

-behaviour(application).

-export([start/2, stop/1]).

start(normal, []) ->
    ok = rabbit_mqtt_prometheus_collector:register(),
    rabbit_mqtt_prometheus_sup:start_link().

stop(_State) ->
    ok = rabbit_mqtt_prometheus_collector:unregister().
