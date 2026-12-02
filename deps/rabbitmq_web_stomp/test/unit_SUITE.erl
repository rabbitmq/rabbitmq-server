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
    ok = application:set_env(rabbitmq_web_stomp, stream_buffer_full_timeout, 500),
    try
        {[], S0} = M:init(1, #{}, #{stream_handlers => []}),
        {[], S1} = M:info(1, {switch_protocol, #{}, undefined,
                              #{data_delivery => relay, data_delivery_pid => self()}}, S0),
        Stream = {self(), 1},
        receive {stream_buffer_sync, {Stream, 0}} -> ok after 1000 -> ct:fail(no_sync_state) end,
        {ok, {Stream, 10}} = M:sync(<<0:80>>, {Stream, 0}, true),
        {[], _} = M:info(1, stream_buffer_sync, S1),
        receive stream_buffer_synced -> ok after 1000 -> ct:fail(not_synced) end,
        {[], S2} = M:info(1, {alarm, stream_buffer_full, on}, S1),
        {[], S2a} = M:info(1, stream_buffer_sync, S2),
        receive stream_buffer_full -> ok after 1000 -> ct:fail(not_full) end,
        receive stream_buffer_synced -> ct:fail(synced_while_full) after 100 -> ok end,
        {[], S3} = M:info(1, {alarm, stream_buffer_full, off}, S2a),
        receive stream_buffer_synced -> ok after 1000 -> ct:fail(not_resumed) end,
        receive send_buffer_limit_reached -> ct:fail(timer_not_cancelled)
        after 700 -> ok
        end,
        {[], S4} = M:info(1, {alarm, stream_buffer_full, on}, S3),
        self() ! stream_buffer_full,
        send_buffer_limit_reached = M:sync(<<0:8_000_000>>, {Stream, 0}, true),
        receive {Stream, stream_buffer_sync} -> ok after 1000 -> ct:fail(no_sync) end,
        receive {'$cowboy_relay_command', Stream, passive} -> ok after 1000 -> ct:fail(not_passive) end,
        receive {'$cowboy_relay_command', Stream, active} -> ok after 1000 -> ct:fail(not_active) end,
        {[{internal_error, buffer_full, _}], _} = M:info(1, {'EXIT', self(), normal}, S4),
        {[], _} = M:info(1, {alarm, connection_buffer_full, on}, S1),
        receive send_buffer_limit_reached -> ok after 1000 -> ct:fail(not_stopped) end,
        {[], S5} = M:info(1, {'EXIT', self(), normal}, S1),
        {[{internal_error, buffer_full, _}], _} = M:info(1, {alarm, connection_buffer_full, on}, S5)
    after
        ok = application:unset_env(rabbitmq_web_stomp, stream_buffer_full_timeout)
    end.
