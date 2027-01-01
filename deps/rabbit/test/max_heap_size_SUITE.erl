%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(max_heap_size_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").

-import(rabbit_ct_broker_helpers, [rpc/4, rpc/5]).
-import(amqp_utils, [init/1, close/1, connection_config/1,
                     wait_for_credit/1, close_connection_sync/1]).

all() ->
    [{group, tests}].

groups() ->
    [{tests, [], [unauthenticated,
                  default_is_memory_high_watermark,
                  zero_memory_high_watermark,
                  absolute_value,
                  session_exceeds_limit]}].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(rabbitmq_amqp_client),
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config, {rmq_nodename_suffix, Group}),
    rabbit_ct_helpers:run_steps(Config1,
                                rabbit_ct_broker_helpers:setup_steps() ++
                                rabbit_ct_client_helpers:setup_steps()).

end_per_group(_, Config) ->
    rabbit_ct_helpers:run_steps(Config,
                                rabbit_ct_client_helpers:teardown_steps() ++
                                rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    ok = rpc(Config, application, unset_env, [rabbit, max_heap_size]),
    ok = rpc(Config, vm_memory_monitor, set_vm_memory_high_watermark, [0.6]),
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

unauthenticated(_Config) ->
    {Pid, Ref} = spawn_monitor(
                   fun() ->
                           ok = rabbit_process_flag:set_max_heap_size_unauthenticated(rabbit),
                           Bins = [binary:copy(<<0>>, 1024 * 1024) || _ <- lists:seq(1, 32)],
                           erlang:garbage_collect(),
                           exit({survived, length(Bins)})
                   end),
    receive
        {'DOWN', Ref, process, Pid, Reason} ->
            ?assertEqual(killed, Reason)
    end.

default_is_memory_high_watermark(Config) ->
    MemoryLimit = rpc(Config, vm_memory_monitor, get_memory_limit, []),
    WordSize = erlang:system_info(wordsize),
    assert_max_heap_size(MemoryLimit div WordSize, Config),

    ok = rpc(Config, vm_memory_monitor, set_vm_memory_high_watermark, [{absolute, "1GiB"}]),
    assert_max_heap_size(1024 * 1024 * 1024 div WordSize, Config).

%% `rabbitmqctl set_vm_memory_high_watermark 0' blocks all publishers.
%% Clients must still be able to connect.
zero_memory_high_watermark(Config) ->
    ok = rpc(Config, vm_memory_monitor, set_vm_memory_high_watermark, [0]),
    assert_max_heap_size(0, Config).

absolute_value(Config) ->
    ok = set_max_heap_size(Config, 40_000_000),
    assert_max_heap_size(40_000_000, Config),

    ok = set_max_heap_size(Config, 0),
    assert_max_heap_size(0, Config).

session_exceeds_limit(Config) ->
    QName = atom_to_binary(?FUNCTION_NAME),
    Address = rabbitmq_amqp_address:queue(QName),
    NumMsgs = 10_000,
    {_, Session1, LinkPair} = Init = init(Config),
    {ok, _} = rabbitmq_amqp_client:declare_queue(LinkPair, QName, #{}),
    {ok, Sender} = amqp10_client:attach_sender_link_sync(Session1, <<"sender">>, Address),
    ok = wait_for_credit(Sender),
    ok = amqp_utils:send_messages(Sender, NumMsgs, false),
    ok = amqp_utils:wait_for_accepts(NumMsgs),
    [SessionPid1] = rpc(Config, rabbit_amqp_session, list_local, []),

    ok = set_max_heap_size(Config, 250_000),
    {ok, Connection2} = amqp10_client:open_connection(connection_config(Config)),
    {ok, Session2} = amqp10_client:begin_session_sync(Connection2),
    [SessionPid2] = rpc(Config, rabbit_amqp_session, list_local, []) -- [SessionPid1],
    Ref = monitor(process, SessionPid2),

    %% The session keeps state for every delivery that the client does not settle.
    {ok, Receiver} = amqp10_client:attach_receiver_link(
                       Session2, <<"receiver">>, Address, unsettled),
    ok = amqp10_client:flow_link_credit(Receiver, NumMsgs, never),
    receive
        {'DOWN', Ref, process, SessionPid2, Reason} ->
            ?assertEqual(killed, Reason)
    after 30_000 ->
              ct:fail(session_not_killed)
    end,
    receive
        {amqp10_event, {connection, Connection2, {closed, _}}} ->
            ok
    after 30_000 ->
              ct:fail(connection_not_closed)
    end,

    %% Other clients are unaffected, and the messages are requeued.
    ?awaitMatch({ok, #{message_count := NumMsgs}},
                rabbitmq_amqp_client:get_queue(LinkPair, QName),
                30_000),
    ?assertEqual([SessionPid1], rpc(Config, rabbit_amqp_session, list_local, [])),
    {ok, _} = rabbitmq_amqp_client:delete_queue(LinkPair, QName),
    close(Init).

%% -------------------------------------------------------------------
%% Helpers.
%% -------------------------------------------------------------------

set_max_heap_size(Config, Words) ->
    rpc(Config, application, set_env, [rabbit, max_heap_size, Words]).

assert_max_heap_size(Words, Config) ->
    {Conn, Ch} = rabbit_ct_client_helpers:open_connection_and_channel(Config),
    {ok, Connection} = amqp10_client:open_connection(connection_config(Config)),
    {ok, _} = amqp10_client:begin_session_sync(Connection),

    Limits = rpc(Config, ?MODULE, max_heap_sizes, []),
    ?assertMatch([_, _, _, _, _], Limits),
    [?assertMatch(#{size := Words,
                    kill := true,
                    include_shared_binaries := false}, Limit) || Limit <- Limits],

    ok = close_connection_sync(Connection),
    ok = rabbit_ct_client_helpers:close_connection_and_channel(Conn, Ch),
    ?awaitMatch([], rpc(Config, ?MODULE, max_heap_sizes, []), 30_000).

max_heap_sizes() ->
    Pids = rabbit_networking:local_connections() ++
           rabbit_channel:list_local() ++
           rabbit_amqp_session:list_local() ++
           [Pid || Pid <- processes(),
                   proc_lib:translate_initial_call(Pid) =:= {rabbit_amqp_writer, init, 1}],
    [Limit || Pid <- Pids,
              {max_heap_size, Limit} <- [process_info(Pid, max_heap_size)]].
