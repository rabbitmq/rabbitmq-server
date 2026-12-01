%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_SUITE).

-compile(export_all).

all() ->
    [
        get_tcp_conf,
        get_tcp_port,
        get_binding_address,
        stream_handler_send_buffer_full
    ].


%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

get_tcp_conf(_Config) ->
    [{ip, {127, 0, 0, 1}}, {port, 15674}] = lists:sort(rabbit_web_stomp_listener:get_tcp_conf(
        [{ip, {127, 0, 0, 1}}, {port, 1245}], 15674
    )),
    [{ip, {127, 0, 0, 1}}, {port, 15674}] = lists:sort(rabbit_web_stomp_listener:get_tcp_conf(
        [{ip, {127, 0, 0, 1}}], 15674
    )),
    [{port, 15674}] = lists:sort(rabbit_web_stomp_listener:get_tcp_conf(
        [], 15674
    )),
    ok.

get_tcp_port(_Config) ->
    15674 = rabbit_web_stomp_listener:get_tcp_port([{port, 15674}]),
    15674 = rabbit_web_stomp_listener:get_tcp_port([{port, 15674}, {tcp_config, []}]),
    12345 = rabbit_web_stomp_listener:get_tcp_port([{port, 15674}, {tcp_config, [{port, 12345}]}]),
    ok.

get_binding_address(_Config) ->
    "0.0.0.0" = rabbit_web_stomp_listener:get_binding_address([]),
    "192.168.1.10" = rabbit_web_stomp_listener:get_binding_address([{ip, "192.168.1.10"}]),
    "192.168.1.10" = rabbit_web_stomp_listener:get_binding_address([{ip, {192, 168, 1, 10}}]),
    ok.

stream_handler_send_buffer_full(_Config) ->
    M = rabbit_web_stomp_stream_handler,
    ok = application:set_env(rabbitmq_web_stomp, send_buffer_full_timeout, 100),
    try
        {[], S0} = M:init(1, #{}, #{stream_handlers => []}),
        Upgrade = fun(Pid) ->
                          {[], S} = M:info(1, {switch_protocol, #{}, undefined,
                                               #{data_delivery => relay, data_delivery_pid => Pid}}, S0),
                          S
                  end,
        Spawn = fun() ->
                        Pid = spawn(fun() -> receive after infinity -> ok end end),
                        {Pid, monitor(process, Pid)}
                end,
        AwaitTimeout = fun() ->
                               receive {{_, 1}, T = {send_buffer_full_timeout, _}} -> T
                               after 1000 -> ct:fail(no_timeout)
                               end
                       end,

        {[], A1} = M:info(1, {alarm, stream_buffer_full, on}, Upgrade(self())),
        receive {send_buffer_full, true} -> ok after 1000 -> ct:fail(not_paused) end,
        {[], _} = M:info(1, {alarm, stream_buffer_full, off}, A1),
        receive {send_buffer_full, false} -> ok after 1000 -> ct:fail(not_resumed) end,
        receive {{_, 1}, {send_buffer_full_timeout, _}} -> ct:fail(timer_not_cancelled)
        after 300 -> ok
        end,

        {Relay1, MRef1} = Spawn(),
        {[], B1} = M:info(1, {alarm, stream_buffer_full, on}, Upgrade(Relay1)),
        {[], B2} = M:info(1, AwaitTimeout(), B1),
        receive {'DOWN', MRef1, process, Relay1, shutdown} -> ok
        after 1000 -> ct:fail(relay_not_stopped)
        end,
        {[{internal_error, buffer_full, _}], _} = M:info(1, {'EXIT', Relay1, shutdown}, B2),

        {Relay2, _} = Spawn(),
        {[], C1} = M:info(1, {alarm, stream_buffer_full, on}, Upgrade(Relay2)),
        {[], C2} = M:info(1, {'EXIT', Relay2, normal}, C1),
        {[], C3} = M:info(1, {alarm, stream_buffer_full, off}, C2),
        {[{internal_error, buffer_full, _}], _} = M:info(1, AwaitTimeout(), C3),

        {Relay5, _} = Spawn(),
        {[], F1} = M:info(1, {'EXIT', Relay5, normal}, Upgrade(Relay5)),
        {[{internal_error, buffer_full, _}], _} = M:info(1, AwaitTimeout(), F1),

        {Relay3, MRef3} = Spawn(),
        {[], D1} = M:info(1, {alarm, stream_buffer_full, on}, Upgrade(Relay3)),
        {[], D2} = M:info(1, {alarm, connection_buffer_full, on}, D1),
        receive {'DOWN', MRef3, process, Relay3, shutdown} -> ok
        after 1000 -> ct:fail(relay_not_stopped)
        end,
        {[{internal_error, buffer_full, _}], _} = M:info(1, {'EXIT', Relay3, shutdown}, D2),
        receive {{_, 1}, {send_buffer_full_timeout, _}} -> ct:fail(timer_not_cancelled)
        after 300 -> ok
        end,

        {Relay4, _} = Spawn(),
        {[], E1} = M:info(1, {'EXIT', Relay4, normal}, Upgrade(Relay4)),
        {[{internal_error, buffer_full, _}], _} = M:info(1, {alarm, connection_buffer_full, on}, E1)
    after
        ok = application:unset_env(rabbitmq_web_stomp, send_buffer_full_timeout)
    end.
