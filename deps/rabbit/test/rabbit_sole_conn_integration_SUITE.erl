%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers
%% to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_sole_conn_integration_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").

-export([suite/0,
         all/0,
         groups/0,
         init_per_suite/1,
         end_per_suite/1,
         init_per_group/2,
         end_per_group/2,
         init_per_testcase/2,
         end_per_testcase/2,

         cluster_should_grow_with_tick/1
        ]).

-define(CID1, <<"id-1">>).
-define(CID2, <<"id-2">>).
-define(CID3, <<"id-3">>).
-define(USER, <<"user-1">>).
-define(STORE_ID, rabbit_sole_conn:get_store_id()).
-define(SOLE_CONN_MOD, rabbit_sole_conn).
-define(SOLE_CONN_GEN_SERVER_SUP, rabbit_sole_conn_sup).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [
     {group, unclustered}
    ].

groups() ->
    [
     {unclustered, [],
      [
       {cluster_size_4, [],
        [
         cluster_should_grow_with_tick
        ]}
      ]}
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config, []).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(unclustered, Config) ->
    rabbit_ct_helpers:set_config(Config, [{rmq_nodes_clustered, false}]);
init_per_group(cluster_size_4, Config) ->
    rabbit_ct_helpers:set_config(Config, [{rmq_nodes_count, 4}]).

end_per_group(_, Config) ->
    Config.

init_per_testcase(Testcase, Config) ->
    Config1 = rabbit_ct_helpers:testcase_started(Config, Testcase),
    Config2 = rabbit_ct_helpers:set_config(
                Config1, [{rmq_nodename_suffix, Testcase}]),
    Config3 = rabbit_ct_helpers:merge_app_env(
                Config2, {rabbit, [{sole_connection_tick_interval, 5000}]}),
    Config4 = rabbit_ct_helpers:run_steps(
                Config3,
                rabbit_ct_broker_helpers:setup_steps() ++
                rabbit_ct_client_helpers:setup_steps()),
    case Config4 of
        {skip, _} ->
            Config4;
        _ ->
            Nodes = rabbit_ct_broker_helpers:get_node_configs(
                      Config4, nodename),
            Ret = rabbit_ct_broker_helpers:enable_feature_flag(
                    Config4, Nodes, 'rabbitmq_4.4.0'),
            case Ret of
                ok ->
                    lists:foreach(
                      fun(Node) ->
                              rabbit_ct_broker_helpers:add_code_path_to_node(
                                Node, ?MODULE)
                      end, Nodes),
                    Config4;
                {skip, _} ->
                    _ = rabbit_ct_helpers:run_steps(
                          Config4,
                          rabbit_ct_client_helpers:teardown_steps() ++
                          rabbit_ct_broker_helpers:teardown_steps()),
                    Ret
            end
    end.

end_per_testcase(Testcase, Config) ->
    Config1 = rabbit_ct_helpers:run_steps(
                Config,
                rabbit_ct_client_helpers:teardown_steps() ++
                rabbit_ct_broker_helpers:teardown_steps()),
    rabbit_ct_helpers:testcase_finished(Config1, Testcase).

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

cluster_should_grow_with_tick(Config) ->
    [Node1, Node2, Node3, Node4] = rabbit_ct_broker_helpers:get_node_configs(
                                     Config, nodename),
    InitialNodes = [SeedNode | NonSeedNodes] = [Node2, Node1],
    NodesToAdd = [Node4, Node3],

    %% Restrict eager expansion to Node1 and Node2, so that Node3 is only
    %% added by the periodic resize tick, which still reads list_running and
    %% list_members
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 ok,
                 rabbit_control_helper:command(
                   join_cluster, Node, [atom_to_list(SeedNode)], []))
      end, NonSeedNodes),

    ct:pal("Triggering acquire/4 on seed node (~p)", [SeedNode]),
    Pid1 = spawn_disposable(Config, SeedNode),
    ok = acq_ref_conn(Config, ?CID1, ?USER, Pid1),

    SortedInitialNodes = lists:sort(InitialNodes),
    lists:foreach(
      fun(Node) ->
              ?awaitMatch(
                 SortedInitialNodes, store_nodes(Config, Node),
                 30000)
      end, InitialNodes),

    %% Add `NodesToAdd' to the cluster.
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 ok,
                 rabbit_control_helper:command(
                   join_cluster, Node, [atom_to_list(SeedNode)], []))
      end, NodesToAdd),
    AllNodes = InitialNodes ++ NodesToAdd,

    %% Wait until the tick adds `NodesToAdd'
    SortedAllNodes = lists:sort(AllNodes),
    lists:foreach(
      fun(Node) ->
              ?awaitMatch(
                 SortedAllNodes, store_nodes(Config, Node),
                 30000)
      end, AllNodes),

    %% Check nodes are working as expected
    Pid2 = spawn_disposable(Config, lists:nth(2, AllNodes)),
    ok = acq_ref_conn(Config, ?CID2, ?USER, Pid2),
    Pid3 = spawn_disposable(Config, lists:nth(3, AllNodes)),
    ok = acq_ref_conn(Config, ?CID3, ?USER, Pid3),

    %% Simulate a conflict with a connection on the first node from
    %% `NodesToAdd'.
    Pid4 = spawn_disposable(Config, hd(NodesToAdd)),
    ?assertEqual(
       {error, refuse_connection},
       acq_ref_conn(Config, ?CID1, ?USER, Pid4)),

    %% Cleanup the dummy processes
    kill_disposable(Config, Pid1),
    kill_disposable(Config, Pid2),
    kill_disposable(Config, Pid3),
    kill_disposable(Config, Pid4),
    ok.

%% -------------------------------------------------------------------
%% Internal helpers.
%% -------------------------------------------------------------------

spawn_disposable(Config, Node) ->
    rabbit_ct_broker_helpers:rpc(
      Config, Node, erlang, spawn, [fun() -> receive die -> ok end end]).

kill_disposable(Config, Pid) ->
    Node = node(Pid),
    rabbit_ct_broker_helpers:rpc(Config, Node, erlang, exit, [Pid, kill]).

acq_ref_conn(Config, CID, Username, Pid) ->
    Node = node(Pid),
    VHost = <<"/">>,
    rabbit_ct_broker_helpers:rpc(
      Config, Node, ?SOLE_CONN_MOD, acquire,
      [refuse_connection, VHost, CID, Username, Pid]).

store_nodes(Config, Node) ->
    {ok, Nodes} = rabbit_ct_broker_helpers:rpc(
                    Config, Node, khepri_cluster, nodes, [?STORE_ID]),
    Nodes.
