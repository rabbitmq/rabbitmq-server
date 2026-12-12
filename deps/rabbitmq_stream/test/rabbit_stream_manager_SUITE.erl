%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_stream_manager_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("rabbit/include/rabbit_stream_queue.hrl").

-import(rabbit_ct_helpers,
        [set_config/2,
         run_setup_steps/2,
         setup_steps/0,
         merge_app_env/2]).

-compile(export_all).

-define(TEST_MAX_SUPER_STREAM_PARTITIONS, 5).

all() ->
    [{group, non_parallel_tests}].

groups() ->
    [{non_parallel_tests, [],
      [manage_super_stream,
       delete_super_stream_reports_failed_partition,
       delete_super_stream_reports_failed_exchange,
       delete_super_stream_deduplicates_partitions,
       manage_super_stream_max_partitions,
       manage_super_stream_max_partitions_infinity,
       lookup_leader,
       lookup_member,
       partition_index,
       reset_offset,
       create_stream_with_initial_offset,
       create_stream_with_negative_initial_offset,
       create_stream_with_too_large_initial_offset,
       create_stream_with_invalid_max_age,
       create_super_stream_with_max_age,
       route_on_recent_history_exchange]}].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    case rabbit_ct_helpers:is_mixed_versions() of
        true ->
            {skip, "mixed version clusters are not supported"};
        _ ->
            rabbit_ct_helpers:log_environment(),
            Config
    end.

end_per_suite(Config) ->
    Config.

init_per_group(_, Config) ->
    Config1 = set_config(Config,
                         [{rmq_nodes_clustered, false},
                          {rabbitmq_ct_tls_verify, verify_none},
                          {rabbitmq_stream, verify_none}
                         ]),

    RmqAppConf = {rabbit,
                  [{core_metrics_gc_interval,
                    1000}]},
    RmqStreamAppConf = {rabbitmq_stream,
                        [{connection_negotiation_step_timeout, 500},
                         {max_super_stream_partitions, ?TEST_MAX_SUPER_STREAM_PARTITIONS}]},
    run_setup_steps(Config1,
                    [fun(StepConfig) ->
                             merge_app_env(StepConfig, RmqAppConf)
                     end,
                     fun(StepConfig) ->
                             merge_app_env(StepConfig, RmqStreamAppConf)
                     end]
                    ++ rabbit_ct_broker_helpers:setup_steps()).

end_per_group(_, Config) ->
    rabbit_ct_helpers:run_steps(Config,
                                rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(manage_super_stream_max_partitions_infinity = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config,
                                      0,
                                      application,
                                      set_env,
                                      [rabbitmq_stream, max_super_stream_partitions, infinity]),
    rabbit_ct_helpers:testcase_started(Config, TestCase);
init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(manage_super_stream_max_partitions_infinity = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config,
                                      0,
                                      application,
                                      set_env,
                                      [rabbitmq_stream, max_super_stream_partitions,
                                       ?TEST_MAX_SUPER_STREAM_PARTITIONS]),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(route_on_recent_history_exchange = TestCase, Config) ->
    ok = rabbit_ct_broker_helpers:disable_plugin(Config, 0,
                                                 "rabbitmq_recent_history_exchange"),
    rabbit_ct_helpers:testcase_finished(Config, TestCase);
end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

lookup_leader(Config) ->
    Stream = <<"stream_manager_lookup_leader_stream">>,
    ?assertMatch({ok, _}, create_stream(Config, Stream)),

    {ok, Pid} = lookup_leader(Config, Stream),
    ?assert(is_pid(Pid)),

    ?assertEqual({error, not_found}, lookup_leader(Config, <<"foo">>)),

    ?assertEqual({ok, deleted}, delete_stream(Config, Stream)).

lookup_member(Config) ->
    Stream = <<"stream_manager_lookup_member_stream">>,
    ?assertMatch({ok, _}, create_stream(Config, Stream)),

    {ok, Pid} = lookup_member(Config, Stream),
    ?assert(is_pid(Pid)),

    ?assertEqual({error, not_found}, lookup_member(Config, <<"foo">>)),

    ?assertEqual({ok, deleted}, delete_stream(Config, Stream)).

manage_super_stream(Config) ->
    %% create super stream
    ?assertEqual(ok,
                 create_super_stream(Config,
                                     <<"invoices">>,
                                     [<<"invoices-0">>, <<"invoices-1">>,
                                      <<"invoices-2">>],
                                     [<<"0">>, <<"1">>, <<"2">>])),
    %% get the correct partitions
    ?assertEqual({ok,
                  [<<"invoices-0">>, <<"invoices-1">>, <<"invoices-2">>]},
                 partitions(Config, <<"invoices">>)),

    [?assertEqual({ok, [Partition]},
                  route(Config, RoutingKey, <<"invoices">>))
     || {Partition, RoutingKey}
            <- [{<<"invoices-0">>, <<"0">>}, {<<"invoices-1">>, <<"1">>},
                {<<"invoices-2">>, <<"2">>}]],

    %% get an error if trying to re-create it
    ?assertMatch({error, _},
                 create_super_stream(Config,
                                     <<"invoices">>,
                                     [<<"invoices-0">>, <<"invoices-1">>,
                                      <<"invoices-2">>],
                                     [<<"0">>, <<"1">>, <<"2">>])),

    %% can delete it
    ?assertEqual(ok, delete_super_stream(Config, <<"invoices">>)),

    %% create a stream with the same name as a potential partition
    ?assertMatch({ok, _}, create_stream(Config, <<"invoices-1">>)),

    %% cannot create the super stream because a partition already exists
    ?assertMatch({error, _},
                 create_super_stream(Config,
                                     <<"invoices">>,
                                     [<<"invoices-0">>, <<"invoices-1">>,
                                      <<"invoices-2">>],
                                     [<<"0">>, <<"1">>, <<"2">>])),

    ?assertMatch({ok, _}, delete_stream(Config, <<"invoices-1">>)),

    %% not the same number of partitions and binding keys
    ?assertMatch({error, {validation_failed, _}},
                 create_super_stream(Config,
                                     <<"invoices">>,
                                     [<<"invoices-0">>, <<"invoices-1">>],
                                     [<<"0">>])),

    ok.

delete_super_stream_reports_failed_partition(Config) ->
    SuperStream = <<"super-stream-delete-failure">>,
    ExistingPartition = <<"super-stream-delete-failure-0">>,
    MissingPartition = <<"missing-super-stream-partition">>,
    ?assertEqual(ok,
                 create_super_stream(Config,
                                     SuperStream,
                                     [ExistingPartition],
                                     [<<"0">>])),
    ?assertEqual({error,
                  {partitions_not_deleted,
                   [ExistingPartition],
                   [{MissingPartition, reference_not_found}]}},
                 rpc(Config,
                     rabbit_stream_manager,
                     delete_super_stream,
                     [<<"/">>, SuperStream,
                      [ExistingPartition, MissingPartition], <<"guest">>])),
    %% The existing partition was removed, but the exchange is retained so a
    %% normal deletion retry can complete the Super Stream cleanup.
    ?assertEqual({ok, []}, partitions(Config, SuperStream)),
    ?assertEqual(ok, delete_super_stream(Config, SuperStream)),
        ?assertEqual({error, stream_not_found}, partitions(Config, SuperStream)),
    ok.

delete_super_stream_reports_failed_exchange(Config) ->
    SuperStream = <<"super-stream-delete-exchange-failure">>,
    Partition = <<"super-stream-delete-exchange-failure-0">>,
    ?assertEqual(ok,
                 create_super_stream(Config,
                                     SuperStream,
                                     [Partition],
                                     [<<"0">>])),
    ok = rpc(Config, meck, new, [rabbit_exchange, [no_link, passthrough]]),
    ok = rpc(Config, meck, expect,
             [rabbit_exchange, ensure_deleted, 3, {error, timeout}]),
    try
        ?assertEqual({error, {exchange_not_deleted, [Partition], timeout}},
                     rpc(Config,
                         rabbit_stream_manager,
                         delete_super_stream,
                         [<<"/">>, SuperStream, [Partition], <<"guest">>]))
    after
        ok = rpc(Config, meck, unload, [rabbit_exchange])
    end,
    %% The partition was removed, but the exchange is retained since its
    %% deletion failed, so a normal deletion retry can complete the cleanup.
    ?assertEqual({ok, []}, partitions(Config, SuperStream)),
    ?assertEqual(ok, delete_super_stream(Config, SuperStream)),
    ?assertEqual({error, stream_not_found}, partitions(Config, SuperStream)),
    ok.

delete_super_stream_deduplicates_partitions(Config) ->
    SuperStream = <<"super-stream-delete-duplicate-partition">>,
    Partition = <<"super-stream-delete-duplicate-partition-0">>,
    ?assertEqual(ok,
                 create_super_stream(Config, SuperStream, [Partition], [<<"0">>])),
    C = start_amqp_connection(Config),
    {ok, Ch} = amqp_connection:open_channel(C),
    DuplicateBinding = #'queue.bind'{queue = Partition,
                                     exchange = SuperStream,
                                     routing_key = <<"duplicate">>},
    #'queue.bind_ok'{} = amqp_channel:call(Ch, DuplicateBinding),
    ?assertEqual({ok, [Partition, Partition]}, partitions(Config, SuperStream)),
    ?assertEqual(ok, delete_super_stream(Config, SuperStream)),
    ?assertEqual({error, stream_not_found}, partitions(Config, SuperStream)),
    amqp_connection:close(C),
    ok.

manage_super_stream_max_partitions(Config) ->
    Partitions = ?TEST_MAX_SUPER_STREAM_PARTITIONS + 1,
    Name = <<"invoices">>,
    Streams =[<<Name/binary, "-", (integer_to_binary(K))/binary>> ||
              K <- lists:seq(0, Partitions - 1)],
    RKs = [integer_to_binary(K) || K <- lists:seq(0, Partitions - 1)],

    ?assertEqual({error,
                  {validation_failed,
                   {"The partition number must not exceed 5"}}},
                 create_super_stream(Config, Name, Streams, RKs)),

    ok.

manage_super_stream_max_partitions_infinity(Config) ->
    Partitions = ?TEST_MAX_SUPER_STREAM_PARTITIONS + 1,
    Name = <<"invoices">>,
    Streams =[<<Name/binary, "-", (integer_to_binary(K))/binary>> ||
              K <- lists:seq(0, Partitions - 1)],
    RKs = [integer_to_binary(K) || K <- lists:seq(0, Partitions - 1)],

    ?assertEqual(ok,
                 create_super_stream(Config, Name, Streams, RKs)),
    ?assertEqual({ok, Streams},
                 partitions(Config, <<"invoices">>)),

    ?assertEqual(ok, delete_super_stream(Config, <<"invoices">>)),
    ok.

partition_index(Config) ->
    % create super stream
    ?assertEqual(ok,
                 create_super_stream(Config,
                                     <<"invoices">>,
                                     [<<"invoices-0">>, <<"invoices-1">>,
                                      <<"invoices-2">>],
                                     [<<"0">>, <<"1">>, <<"2">>])),
    [?assertEqual({ok, Index},
                  partition_index(Config, <<"invoices">>, Stream))
     || {Index, Stream}
            <- [{0, <<"invoices-0">>}, {1, <<"invoices-1">>},
                {2, <<"invoices-2">>}]],

    ?assertEqual(ok, delete_super_stream(Config, <<"invoices">>)),

    C = start_amqp_connection(Config),
    {ok, Ch} = amqp_connection:open_channel(C),

    StreamsWithIndexes =
        [<<"invoices-0">>, <<"invoices-1">>, <<"invoices-2">>],
    create_super_stream_topology(<<"invoices">>, StreamsWithIndexes, Ch),

    [?assertEqual({ok, Index},
                  partition_index(Config, <<"invoices">>, Stream))
     || {Index, Stream}
            <- [{0, <<"invoices-0">>}, {1, <<"invoices-1">>},
                {2, <<"invoices-2">>}]],

    delete_super_stream_topology(<<"invoices">>, StreamsWithIndexes, Ch),

    StreamsWithNoIndexes =
        [<<"invoices-amer">>, <<"invoices-emea">>, <<"invoices-apac">>],
    create_super_stream_topology(<<"invoices">>, StreamsWithNoIndexes,
                                 Ch),

    [?assertEqual({ok, -1},
                  partition_index(Config, <<"invoices">>, Stream))
     || Stream
            <- [<<"invoices-amer">>, <<"invoices-emea">>, <<"invoices-apac">>]],

    delete_super_stream_topology(<<"invoices">>, StreamsWithNoIndexes,
                                 Ch),

    amqp_connection:close(C),
    ok.

reset_offset(Config) ->
    S = atom_to_binary(?FUNCTION_NAME, utf8),
    Ref = <<"app">>,
    ?assertMatch({ok, _}, create_stream(Config, S)),

    {ok, Pid} = lookup_leader(Config, S),

    ?assertEqual(undefined, query_offset(Config, Pid, Ref)),
    ?assertEqual({error, no_reference}, reset_offset(Config, S, Ref)),
    ok = store_offset(Config, Pid, Ref, 42),
    ?assertEqual({offset, 42}, query_offset(Config, Pid, Ref)),
    ?assertEqual(ok, reset_offset(Config, S, Ref)),
    ?assertEqual({offset, 0}, query_offset(Config, Pid, Ref)),

    ?assertEqual({error, not_found},
                 reset_offset(Config, <<"does-not-exist">>, Ref)),

    ?assertEqual({ok, deleted}, delete_stream(Config, S)).

create_stream_with_initial_offset(Config) ->
    S = atom_to_binary(?FUNCTION_NAME, utf8),
    ?assertMatch({ok, _},
                 create_stream(Config, S,
                               #{<<"stream-initial-offset">> => <<"1000">>})),
    {ok, Pid} = lookup_leader(Config, S),
    ?assertEqual({ok, 1000}, resolve_offset_spec(Config, Pid, first)),
    ?assertEqual({ok, 1000}, resolve_offset_spec(Config, Pid, next)),
    ?assertEqual({ok, deleted}, delete_stream(Config, S)).

create_stream_with_negative_initial_offset(Config) ->
    S = atom_to_binary(?FUNCTION_NAME, utf8),
    ?assertEqual({error, validation_failed},
                 create_stream(Config, S,
                               #{<<"stream-initial-offset">> => <<"-1">>})).

create_stream_with_too_large_initial_offset(Config) ->
    S = atom_to_binary(?FUNCTION_NAME, utf8),
    %% unlike an AMQP 0-9-1 'long', the protocol has no type ceiling of its own
    TooLarge = integer_to_binary(?MAX_STREAM_INITIAL_OFFSET + 1),
    ?assertEqual({error, validation_failed},
                 create_stream(Config, S,
                               #{<<"stream-initial-offset">> => TooLarge})).

create_stream_with_invalid_max_age(Config) ->
    S = atom_to_binary(?FUNCTION_NAME, utf8),
    Padded = <<(binary:copy(<<"0">>, 255))/binary, "1D">>,
    [?assertEqual({error, validation_failed},
                  create_stream(Config, S, #{<<"max-age">> => MaxAge}))
     || MaxAge <- [[1, 2, 3], Padded, <<"7days">>]].

create_super_stream_with_max_age(Config) ->
    Ss = atom_to_binary(?FUNCTION_NAME, utf8),
    Partitions = [<<Ss/binary, "-0">>, <<Ss/binary, "-1">>],
    ?assertEqual(ok,
                 create_super_stream(Config, Ss, Partitions, [<<"0">>, <<"1">>],
                                     #{<<"max-age">> => <<"1D">>})),
    [begin
         {ok, Q} = rpc(Config, rabbit_amqqueue, lookup,
                       [rabbit_misc:r(<<"/">>, queue, P)]),
         ?assertEqual({longstr, <<"1D">>},
                      rabbit_misc:table_lookup(amqqueue:get_arguments(Q),
                                               <<"x-max-age">>))
     end || P <- Partitions],
    ?assertEqual(ok, delete_super_stream(Config, Ss)).

resolve_offset_spec(Config, Pid, OffsetSpec) ->
    rpc(Config, osiris, resolve_offset_spec, [Pid, OffsetSpec, #{}]).

query_offset(Config, Pid, Ref) ->
    rpc(Config, osiris, read_tracking, [Pid, Ref]).

store_offset(Config, Pid, Ref, Offset) ->
    rpc(Config, osiris, write_tracking, [Pid, Ref, {offset, Offset}]).

reset_offset(Config, S, Ref) ->
    rpc(Config, rabbit_stream_manager, reset_offset, [<<"/">>, S, Ref]).

create_super_stream(Config, Name, Partitions, RKs) ->
    create_super_stream(Config, Name, Partitions, RKs, #{}).

create_super_stream(Config, Name, Partitions, RKs, Arguments) ->
    rpc(Config, rabbit_stream_manager, create_super_stream,
        [<<"/">>, Name, Partitions, Arguments, RKs, <<"guest">>]).

delete_super_stream(Config, Name) ->
    rpc(Config, rabbit_stream_manager, delete_super_stream,
        [<<"/">>, Name, <<"guest">>]).

create_stream(Config, Name) ->
    create_stream(Config, Name, #{}).

create_stream(Config, Name, Arguments) ->
    rpc(Config, rabbit_stream_manager, create,
        [<<"/">>, Name, Arguments, <<"guest">>]).

delete_stream(Config, Name) ->
    rpc(Config, rabbit_stream_manager, delete, [<<"/">>, Name, <<"guest">>]).

lookup_leader(Config, Name) ->
    rpc(Config, rabbit_stream_manager, lookup_leader, [<<"/">>, Name]).

lookup_member(Config, Name) ->
    rpc(Config, rabbit_stream_manager, lookup_member, [<<"/">>, Name]).

partitions(Config, Name) ->
    rpc(Config, rabbit_stream_manager, partitions, [<<"/">>, Name]).

route(Config, RoutingKey, SuperStream) ->
    rpc(Config, rabbit_stream_manager, route,
        [RoutingKey, <<"/">>, SuperStream]).

route_on_recent_history_exchange(Config) ->
    ok = rabbit_ct_broker_helpers:enable_plugin(Config, 0,
                                                "rabbitmq_recent_history_exchange"),
    X = <<"stream_manager_route_recent_history_x">>,
    Q = <<"stream_manager_route_recent_history_q">>,
    Conn = start_amqp_connection(Config),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    #'exchange.declare_ok'{} =
        amqp_channel:call(Ch, #'exchange.declare'{exchange = X,
                                                  type = <<"x-recent-history">>}),
    ?assertEqual({ok, no_route}, route(Config, <<"key">>, X)),
    #'queue.declare_ok'{} =
        amqp_channel:call(Ch, #'queue.declare'{queue = Q,
                                               durable = true,
                                               arguments = [{<<"x-queue-type">>,
                                                             longstr,
                                                             <<"quorum">>}]}),
    #'queue.bind_ok'{} =
        amqp_channel:call(Ch, #'queue.bind'{queue = Q,
                                            exchange = X,
                                            routing_key = <<"key">>}),
    rabbit_ct_helpers:await_condition(
      fun() ->
              #'queue.declare_ok'{message_count = N} =
                  amqp_channel:call(Ch, #'queue.declare'{queue = Q,
                                                         durable = true,
                                                         passive = true}),
              N >= 1
      end),
    #'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = Q}),
    #'exchange.delete_ok'{} = amqp_channel:call(Ch, #'exchange.delete'{exchange = X}),
    ok = amqp_connection:close(Conn).

partition_index(Config, SuperStream, Stream) ->
    rpc(Config, rabbit_stream_manager, partition_index,
        [<<"/">>, SuperStream, Stream]).

rpc(Config, M, F, A) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, M, F, A).

start_amqp_connection(Config) ->
    Port =
        rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Connection} =
        amqp_connection:start(#amqp_params_network{port = Port}),
    Connection.

create_super_stream_topology(SuperStream, Streams, Ch) ->
    ExchangeDeclare =
        #'exchange.declare'{exchange = SuperStream,
                            type = <<"direct">>,
                            passive = false,
                            durable = true,
                            auto_delete = false,
                            internal = false,
                            nowait = false,
                            arguments = []},
    #'exchange.declare_ok'{} = amqp_channel:call(Ch, ExchangeDeclare),

    [begin
         QueueDeclare =
             #'queue.declare'{queue = S,
                              durable = true,
                              exclusive = false,
                              auto_delete = false,
                              arguments =
                                  [{<<"x-queue-type">>, longstr,
                                    <<"stream">>}]},
         #'queue.declare_ok'{} = amqp_channel:call(Ch, QueueDeclare),
         Binding =
             #'queue.bind'{queue = S,
                           exchange = SuperStream,
                           routing_key = S},
         #'queue.bind_ok'{} = amqp_channel:call(Ch, Binding)
     end
     || S <- Streams],
    ok.

delete_super_stream_topology(SuperStream, Streams, Ch) ->
    DeleteExchange = #'exchange.delete'{exchange = SuperStream},
    #'exchange.delete_ok'{} = amqp_channel:call(Ch, DeleteExchange),

    [begin
         DeleteQueue = #'queue.delete'{queue = S},
         #'queue.delete_ok'{} = amqp_channel:call(Ch, DeleteQueue)
     end
     || S <- Streams],
    ok.
