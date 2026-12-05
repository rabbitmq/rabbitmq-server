%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_auth_backend_http_app).

-behaviour(application).
-export([start/2, stop/1]).

-behaviour(supervisor).
-export([init/1]).

start(_Type, _StartArgs) ->
    supervisor:start_link({local,?MODULE},?MODULE,[]).

stop(_State) ->
    ok.

%%----------------------------------------------------------------------------

init([]) ->
    {ok, PoolSize} = application:get_env(rabbitmq_auth_backend_http, pool_size),
    Pool = #{id => http_auth_pool_sup,
             start => {worker_pool_sup, start_link, [PoolSize, http_auth_pool]},
             type => supervisor,
             modules => [worker_pool_sup]},
    {ok, {{one_for_one,3,10}, [Pool]}}.
