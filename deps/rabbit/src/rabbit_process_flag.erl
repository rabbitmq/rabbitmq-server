%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_process_flag).


-export([adjust_for_message_handling_proc/0,
         set_max_heap_size_unauthenticated/1,
         set_max_heap_size/0
        ]).

%% Adjust process flags for processes that handle RabbitMQ messages.
%% For example any process that uses the `rabbit_queue_type' module
%% may benefit from this tuning.
%% @returns `ok'
-spec adjust_for_message_handling_proc() -> ok.
adjust_for_message_handling_proc() ->
    process_flag(message_queue_data, off_heap),
    %% 46422 is the default min_bin_vheap_size; 32x has proven workable in
    %% testing for processes that may buffer messages, whilst not being
    %% ridiculously large.
    process_flag(min_bin_vheap_size, 46422 * 32),
    ok.

%% Limit heap size for unauthenticated connections as a defense-in-depth
%% mechanism to protect the RabbitMQ node against pre-authentication memory
%% exhaustion attacks.
-spec set_max_heap_size_unauthenticated(atom()) -> ok.
set_max_heap_size_unauthenticated(App) ->
    %% 16 MiB by default
    Default = 16 * 1024 * 1024 div erlang:system_info(wordsize),
    Size = application:get_env(App, max_heap_size_unauthenticated, Default),
    _ = erlang:process_flag(max_heap_size, #{size => Size,
                                             kill => true,
                                             error_logger => true,
                                             include_shared_binaries => true}),
    ok.

%% Limit the heap size of a process that serves a single client, so that this
%% client cannot make the node run out of memory.
%% `terminate' does not run when the limit is exceeded.
%% @returns `ok'
-spec set_max_heap_size() -> ok.
set_max_heap_size() ->
    Words = case application:get_env(rabbit, max_heap_size) of
                {ok, Size} ->
                    Size;
                undefined ->
                    vm_memory_monitor:get_cached_memory_limit() div
                    erlang:system_info(wordsize)
            end,
    %% 0 disables the limit.
    _ = process_flag(max_heap_size, #{size => Words,
                                      kill => true,
                                      error_logger => true,
                                      include_shared_binaries => false}),
    ok.
