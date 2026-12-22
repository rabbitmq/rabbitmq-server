%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_db_queue_SUITE).

-include_lib("khepri/include/khepri.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include("amqqueue.hrl").

-export([all/0,
         groups/0,
         init_per_suite/1,
         end_per_suite/1,
         init_per_group/2,
         end_per_group/2,
         init_per_testcase/2,
         end_per_testcase/2,

         create_or_get/1, create_or_get1/1,
         get/1, get1/1,
         get_targets/1, get_targets1/1,
         get_all/1, get_all1/1,
         get_all_by_vhost/1, get_all_by_vhost1/1,
         get_all_by_type/1, get_all_by_type1/1,
         get_all_by_type_and_vhost/1, get_all_by_type_and_vhost1/1,
         get_all_by_type_and_node/1, get_all_by_type_and_node1/1,
         list/1, list1/1,
         count/1, count1/1,
         count_by_vhost/1, count_by_vhost1/1,
         set/1, set1/1,
         delete/1, delete1/1,
         delete_exclusive_queue/1, delete_exclusive_queue1/1,
         delete_if_type_state/1, delete_if_type_state1/1,
         update/1, update1/1,
         try_update/1, try_update1/1,
         update_decorators/1, update_decorators1/1,
         exists/1, exists1/1,
         get_all_durable/1, get_all_durable1/1,
         get_all_durable_by_type/1, get_all_durable_by_type1/1,
         filter_all_durable/1, filter_all_durable1/1,
         get_durable/1, get_durable1/1,
         get_many_durable/1, get_many_durable1/1,
         update_durable/1, update_durable1/1,
         mark_local_durable_queues_stopped/1,
         mark_local_durable_queues_stopped1/1,
         foreach_durable/1, foreach_durable1/1,
         internal_delete/1, internal_delete1/1,
         retry_classic_queue_cleanup/1, retry_classic_queue_cleanup1/1,
         late_classic_queue_delete/1, late_classic_queue_delete1/1,
         delete_transient/1, delete_transient1/1,
         delete_transient_auto_delete_source_v1/1,
         delete_transient_auto_delete_source_v2/1,
         delete_transient_auto_delete_source1/2
        ]).

-define(VHOST, <<"/">>).

all() ->
    [
     {group, all_tests},
     {group, feature_flags}
    ].

groups() ->
    [
     {all_tests, [], all_tests()},
     {feature_flags, [],
      [late_classic_queue_delete,
       delete_transient_auto_delete_source_v1,
       delete_transient_auto_delete_source_v2]}
    ].

all_tests() ->
    [
     create_or_get,
     get,
     get_targets,
     get_all,
     get_all_by_vhost,
     get_all_by_type,
     get_all_by_type_and_vhost,
     get_all_by_type_and_node,
     list,
     count,
     count_by_vhost,
     set,
     delete,
     delete_exclusive_queue,
     delete_if_type_state,
     update,
     try_update,
     update_decorators,
     exists,
     get_all_durable,
     get_all_durable_by_type,
     filter_all_durable,
     get_durable,
     get_many_durable,
     update_durable,
     mark_local_durable_queues_stopped,
     foreach_durable,
     internal_delete,
     retry_classic_queue_cleanup,
     late_classic_queue_delete,
     delete_transient
    ].

%% -------------------------------------------------------------------
%% Test suite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, Group},
        {rmq_nodes_count, 1}
      ]),
    Config2 = case Group of
                  feature_flags ->
                      rabbit_ct_helpers:merge_app_env(
                        Config1,
                        {rabbit, [{forced_feature_flags_on_init, []}]});
                  _ ->
                      Config1
              end,
    rabbit_ct_helpers:run_steps(Config2,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

end_per_group(_Group, Config) ->
    rabbit_ct_helpers:run_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase),
    case lists:member({name, feature_flags}, ?config(tc_group_properties, Config)) of
        true ->
            ok = rabbit_ct_broker_helpers:stop_broker(Config, 0),
            ok = rabbit_ct_broker_helpers:reset_node(Config, 0),
            ok = rabbit_ct_broker_helpers:start_broker(Config, 0);
        false ->
            ok
    end,
    Config.

end_per_testcase(Testcase, Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_db_queue, clear, []),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_db_exchange, clear, []),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_db_binding, clear, []),
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% ---------------------------------------------------------------------------
%% Test Cases
%% ---------------------------------------------------------------------------

create_or_get(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(
               Config, 0, ?MODULE, create_or_get1, [Config]).

create_or_get1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    Q = new_queue(QName, rabbit_classic_queue),
    ?assertEqual({created, Q}, rabbit_db_queue:create_or_get(Q)),
    ?assertEqual({existing, Q}, rabbit_db_queue:create_or_get(Q)),
    %% TODO absent
    passed.

get(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get1, [Config]).

get1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    Q = new_queue(QName, rabbit_classic_queue),
    ok = rabbit_db_queue:set(Q),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    ?assertEqual({error, not_found},
                 rabbit_db_queue:get(rabbit_misc:r(?VHOST, queue, <<"test-queue2">>))),
    passed.

get_targets(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_targets1, [Config]).

get_targets1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    ok = rabbit_db_queue:set(Q),
    Target = {rabbit_classic_queue, none, none},
    QTarget = amqqueue:new_target(QName, Target),
    QTarget2 = amqqueue:new_target(QName2, Target),
    ?assertEqual([QTarget], rabbit_db_queue:get_targets([QName])),
    ?assertEqual([QTarget], rabbit_db_queue:get_targets([QName, QName2])),
    ?assertEqual([], rabbit_db_queue:get_targets([QName2])),
    ok = rabbit_db_queue:set(Q2),
    ?assertEqual(lists:sort([QTarget, QTarget2]),
                 lists:sort(rabbit_db_queue:get_targets([QName, QName2]))),
    passed.

get_all(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_all1, [Config]).

get_all1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    All = lists:sort([Q, Q2]),
    ?assertEqual([], rabbit_db_queue:get_all()),
    set_list([Q, Q2]),
    ?assertEqual(All, lists:sort(rabbit_db_queue:get_all())),
    passed.

get_all_by_vhost(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_all_by_vhost1, [Config]).

get_all_by_vhost1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    All = lists:sort([Q, Q2]),
    ?assertEqual([], rabbit_db_queue:get_all(?VHOST)),
    ?assertEqual([], rabbit_db_queue:get_all(<<"some-vhost">>)),
    set_list([Q, Q2]),
    ?assertEqual(All, lists:sort(rabbit_db_queue:get_all(?VHOST))),
    ?assertEqual([], rabbit_db_queue:get_all(<<"some-vhost">>)),
    passed.

get_all_by_type(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_all_by_type1, [Config]).

get_all_by_type1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(?VHOST, queue, <<"test-queue3">>),
    QName4 = rabbit_misc:r(?VHOST, queue, <<"test-queue4">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_quorum_queue),
    Q3 = new_queue(QName3, rabbit_quorum_queue),
    Q4 = new_queue(QName4, rabbit_stream_queue),
    Quorum = lists:sort([Q2, Q3]),
    ?assertEqual([], rabbit_db_queue:get_all_by_type(rabbit_classic_queue)),
    ?assertEqual([], lists:sort(rabbit_db_queue:get_all_by_type(rabbit_quorum_queue))),
    ?assertEqual([], rabbit_db_queue:get_all_by_type(rabbit_stream_queue)),
    set_list([Q, Q2, Q3, Q4]),
    ?assertEqual([Q], rabbit_db_queue:get_all_by_type(rabbit_classic_queue)),
    ?assertEqual(Quorum, lists:sort(rabbit_db_queue:get_all_by_type(rabbit_quorum_queue))),
    ?assertEqual([Q4], rabbit_db_queue:get_all_by_type(rabbit_stream_queue)),
    passed.

get_all_by_type_and_vhost(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_all_by_type_and_vhost1, [Config]).

get_all_by_type_and_vhost1(_Config) ->
    VHost1 = <<"carrots">>,
    VHost2 = <<"cabage">>,
    QName = rabbit_misc:r(VHost1, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(VHost2, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(VHost2, queue, <<"test-queue3">>),
    QName4 = rabbit_misc:r(VHost1, queue, <<"test-queue4">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_quorum_queue),
    Q3 = new_queue(QName3, rabbit_quorum_queue),
    Q4 = new_queue(QName4, rabbit_stream_queue),
    Quorum = lists:sort([Q2, Q3]),
    ?assertEqual([], rabbit_db_queue:get_all_by_type_and_vhost(rabbit_classic_queue, VHost1)),
    ?assertEqual([], lists:sort(rabbit_db_queue:get_all_by_type_and_vhost(rabbit_quorum_queue, VHost2))),
    ?assertEqual([], rabbit_db_queue:get_all_by_type_and_vhost(rabbit_stream_queue, VHost1)),
    set_list([Q, Q2, Q3, Q4]),
    ?assertEqual([Q], rabbit_db_queue:get_all_by_type_and_vhost(rabbit_classic_queue, VHost1)),
    ?assertEqual(Quorum, lists:sort(rabbit_db_queue:get_all_by_type_and_vhost(rabbit_quorum_queue, VHost2))),
    ?assertEqual([Q4], rabbit_db_queue:get_all_by_type_and_vhost(rabbit_stream_queue, VHost1)),
    passed.

get_all_by_type_and_node(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_all_by_type_and_node1, [Config]).

get_all_by_type_and_node1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(?VHOST, queue, <<"test-queue3">>),
    QName4 = rabbit_misc:r(?VHOST, queue, <<"test-queue4">>),
    Pid = spawn(fun() -> ok end),
    Q = new_queue(QName, rabbit_classic_queue, Pid),
    Q2 = new_queue(QName2, rabbit_quorum_queue),
    Q3 = new_queue(QName3, rabbit_quorum_queue, Pid),
    Q4 = new_queue(QName4, rabbit_stream_queue, Pid),
    Node = node(),
    ?assertEqual([], rabbit_db_queue:get_all_by_type_and_node(?VHOST, rabbit_classic_queue, Node)),
    ?assertEqual([], lists:sort(rabbit_db_queue:get_all_by_type_and_node(?VHOST, rabbit_quorum_queue, Node))),
    ?assertEqual([], rabbit_db_queue:get_all_by_type_and_node(?VHOST, rabbit_stream_queue, Node)),
    set_list([Q, Q2, Q3, Q4]),
    ?assertEqual([Q], rabbit_db_queue:get_all_by_type_and_node(?VHOST, rabbit_classic_queue, Node)),
    ?assertEqual([], rabbit_db_queue:get_all_by_type_and_node(<<"other-vhost">>, rabbit_classic_queue, Node)),
    ?assertEqual([Q3], lists:sort(rabbit_db_queue:get_all_by_type_and_node(?VHOST, rabbit_quorum_queue, Node))),
    ?assertEqual([Q4], rabbit_db_queue:get_all_by_type_and_node(?VHOST, rabbit_stream_queue, Node)),
    passed.

list(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, list1, [Config]).

list1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    All = lists:sort([QName, QName2]),
    ?assertEqual([], rabbit_db_queue:list()),
    set_list([Q, Q2]),
    ?assertEqual(All, lists:sort(rabbit_db_queue:list())),
    passed.

count(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, count1, [Config]).

count1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(?VHOST, queue, <<"test-queue3">>),
    QName4 = rabbit_misc:r(?VHOST, queue, <<"test-queue4">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_quorum_queue),
    Q3 = new_queue(QName3, rabbit_quorum_queue),
    Q4 = new_queue(QName4, rabbit_stream_queue),
    ?assertEqual(0, rabbit_db_queue:count()),
    set_list([Q, Q2, Q3, Q4]),
    ?assertEqual(4, rabbit_db_queue:count()),
    passed.

count_by_vhost(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, count_by_vhost1, [Config]).

count_by_vhost1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(?VHOST, queue, <<"test-queue3">>),
    QName4 = rabbit_misc:r(?VHOST, queue, <<"test-queue4">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_quorum_queue),
    Q3 = new_queue(QName3, rabbit_quorum_queue),
    Q4 = new_queue(QName4, rabbit_stream_queue),
    ?assertEqual(0, rabbit_db_queue:count(?VHOST)),
    set_list([Q, Q2, Q3, Q4]),
    ?assertEqual(4, rabbit_db_queue:count(?VHOST)),
    ?assertEqual(0, rabbit_db_queue:count(<<"other-vhost">>)),
    passed.

set(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, set1, [Config]).

set1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    Q = new_queue(QName, rabbit_classic_queue),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    passed.

delete(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, delete1, [Config]).

delete1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    Q = new_queue(QName, rabbit_classic_queue),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    %% TODO Can we handle the deletions outside of rabbit_db_queue? Probably not because
    %% they should be done in a single transaction, but what a horrid API to have!
    Deletions = rabbit_db_queue:delete(QName, false),
    ?assertEqual(rabbit_binding:new_deletions(), Deletions),
    ?assertEqual(ok, rabbit_db_queue:delete(QName, false)),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(QName)),
    passed.

delete_exclusive_queue(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(
               Config, 0, ?MODULE, delete_exclusive_queue1, [Config]).

delete_exclusive_queue1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-exclusive-queue">>),
    Owner = spawn_link(fun() -> receive stop -> ok end end),
    NotOwner = spawn_link(fun() -> receive stop -> ok end end),
    Q = new_exclusive_queue(QName, rabbit_classic_queue, Owner),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    %% Delete with wrong owner should not delete the queue
    NotOwnerPattern = amqqueue:pattern_match_on_exclusive_owner(NotOwner),
    NotOwnerConditions = [#if_data_matches{pattern = NotOwnerPattern}],
    ?assertEqual(ok, rabbit_db_queue:delete_if(QName, NotOwnerConditions, false)),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    %% Delete with correct owner should delete the queue
    OwnerPattern = amqqueue:pattern_match_on_exclusive_owner(Owner),
    OwnerConditions = [#if_data_matches{pattern = OwnerPattern}],
    Deletions = rabbit_db_queue:delete_if(QName, OwnerConditions, false),
    ?assertEqual(rabbit_binding:new_deletions(), Deletions),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(QName)),
    unlink(Owner),
    unlink(NotOwner),
    Owner ! stop,
    NotOwner ! stop,
    passed.

delete_if_type_state(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(
               Config, 0, ?MODULE, delete_if_type_state1, [Config]).

delete_if_type_state1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-type-state-queue">>),
    Node = node(),
    OldNodes = #{Node => <<"old-uid">>},
    NewNodes = #{Node => <<"new-uid">>},
    Conditions = fun(Nodes) ->
                         Pattern = amqqueue:pattern_match_on_type_state(
                                     #{nodes => Nodes}),
                         [#if_data_matches{pattern = Pattern}]
                 end,
    Q = new_queue(QName, rabbit_quorum_queue),
    OldQ = amqqueue:set_type_state(Q, #{nodes => OldNodes}),
    NewQ = amqqueue:set_type_state(Q, #{nodes => NewNodes}),
    ?assertEqual(ok, rabbit_db_queue:set(NewQ)),
    %% a delete that read the old incarnation does not remove the new one
    ?assertEqual(ok, rabbit_db_queue:delete_if(QName, Conditions(OldNodes), false)),
    ?assertEqual({ok, NewQ}, rabbit_db_queue:get(QName)),
    ?assertEqual(ok, rabbit_db_queue:set(OldQ)),
    ?assertEqual({ok, OldQ}, rabbit_db_queue:get(QName)),
    ?assertEqual(ok, rabbit_db_queue:delete_if(QName, Conditions(NewNodes), false)),
    ?assertEqual({ok, OldQ}, rabbit_db_queue:get(QName)),
    Deletions = rabbit_db_queue:delete_if(QName, Conditions(OldNodes), false),
    ?assertEqual(rabbit_binding:new_deletions(), Deletions),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(QName)),
    passed.

update(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, update1, [Config]).

update1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Pid = spawn(fun() -> ok end),
    Q2 = amqqueue:set_pid(Q, Pid),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    ?assertEqual(Q2, rabbit_db_queue:update(QName, fun(_) -> Q2 end)),
    ?assertEqual({ok, Q2}, rabbit_db_queue:get(QName)),
    ?assertEqual(not_found, rabbit_db_queue:update(QName2, fun(_) -> Q2 end)),
    passed.

try_update(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, try_update1, [Config]).

try_update1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q = new_queue(QName, rabbit_classic_queue),
    Q1 = amqqueue:set_state(Q, stopped),
    Q2 = amqqueue:set_state(Q, crashed),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual({error, nope},
                 rabbit_db_queue:try_update(QName, fun(_) -> {error, nope} end, #{})),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    %% A write between the read and the update makes it read again.
    Self = self(),
    Fun = fun(Current) ->
                  Self ! {read, Current},
                  case Current of
                      Q ->
                          Q1 = rabbit_db_queue:update(QName, fun(_) -> Q1 end),
                          {ok, Q2};
                      Q1 ->
                          {ok, Q2}
                  end
          end,
    ?assertEqual({ok, Q2}, rabbit_db_queue:try_update(QName, Fun, #{})),
    ?assertEqual({ok, Q2}, rabbit_db_queue:get(QName)),
    ?assertEqual([Q, Q1], [receive {read, R} -> R after 0 -> none end
                           || _ <- [1, 2]]),
    ?assertEqual(not_found,
                 rabbit_db_queue:try_update(QName2, fun(Q0) -> {ok, Q0} end, #{})),
    DeleteFirst = fun(Current) ->
                          _ = rabbit_db_queue:delete(QName, false),
                          {ok, Current}
                  end,
    ?assertEqual(not_found, rabbit_db_queue:try_update(QName, DeleteFirst, #{})),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(QName)),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    Recreate = fun(Current) when Current =:= Q ->
                       _ = rabbit_db_queue:delete(QName, false),
                       ok = rabbit_db_queue:set(Q1),
                       {ok, Q2};
                  (_) ->
                       {error, recreated}
               end,
    ?assertEqual({error, recreated},
                 rabbit_db_queue:try_update(QName, Recreate, #{})),
    ?assertEqual({ok, Q1}, rabbit_db_queue:get(QName)),
    passed.

update_decorators(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, update_decorators1, [Config]).

update_decorators1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    Q = new_queue(QName, rabbit_classic_queue),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual({ok, Q}, rabbit_db_queue:get(QName)),
    ?assertEqual(undefined, amqqueue:get_decorators(Q)),
    %% Not really testing we set a decorator, but at least the field is being updated
    ?assertEqual(ok, rabbit_db_queue:update_decorators(QName, [])),
    {ok, Q1} = rabbit_db_queue:get(QName),
    ?assertEqual([], amqqueue:get_decorators(Q1)),
    passed.

exists(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, exists1, [Config]).

exists1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    Q = new_queue(QName, rabbit_classic_queue),
    ?assertEqual(false, rabbit_db_queue:exists(QName)),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual(true, rabbit_db_queue:exists(QName)),
    passed.

get_all_durable(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_all_durable1, [Config]).

get_all_durable1(_Config) ->
    QName1 = rabbit_misc:r(?VHOST, queue, <<"test-queue1">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(?VHOST, queue, <<"test-queue3">>),
    Q1 = new_queue(QName1, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    Q3 = new_queue(QName3, rabbit_classic_queue),
    All = lists:sort([Q1, Q2, Q3]),
    ?assertEqual([], rabbit_db_queue:get_all_durable()),
    set_list(All),
    ?assertEqual(All, lists:sort(rabbit_db_queue:get_all_durable())),
    passed.

get_all_durable_by_type(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_all_durable_by_type1, [Config]).

get_all_durable_by_type1(_Config) ->
    QName1 = rabbit_misc:r(?VHOST, queue, <<"test-queue1">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(?VHOST, queue, <<"test-queue3">>),
    QName4 = rabbit_misc:r(?VHOST, queue, <<"test-queue4">>),
    Q1 = new_queue(QName1, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_quorum_queue),
    Q3 = new_queue(QName3, rabbit_stream_queue),
    Q4 = new_queue(QName4, rabbit_classic_queue),
    All = lists:sort([Q1, Q2, Q3]),
    ok = rabbit_db_queue:set_dirty(Q4),
    ?assertEqual([], rabbit_db_queue:get_all_durable_by_type(rabbit_classic_queue)),
    set_list(All),
    ?assertEqual([Q1], rabbit_db_queue:get_all_durable_by_type(rabbit_classic_queue)),
    ?assertEqual([Q2], rabbit_db_queue:get_all_durable_by_type(rabbit_quorum_queue)),
    ?assertEqual([Q3], rabbit_db_queue:get_all_durable_by_type(rabbit_stream_queue)),
    passed.

filter_all_durable(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, filter_all_durable1, [Config]).

filter_all_durable1(_Config) ->
    QName1 = rabbit_misc:r(?VHOST, queue, <<"test-queue1">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    QName3 = rabbit_misc:r(?VHOST, queue, <<"test-queue3">>),
    Q1 = new_queue(QName1, rabbit_quorum_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    Q3 = new_queue(QName3, rabbit_classic_queue),
    All = lists:sort([Q2, Q3]),
    ?assertEqual([], rabbit_db_queue:filter_all_durable(
                       fun(Q) ->
                               amqqueue:get_type(Q) =:= rabbit_classic_queue
                       end)),
    set_list([Q1, Q2, Q3]),
    ?assertEqual(All, lists:sort(rabbit_db_queue:filter_all_durable(
                                   fun(Q) ->
                                           amqqueue:get_type(Q) =:= rabbit_classic_queue
                                   end))),
    passed.

get_durable(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_durable1, [Config]).

get_durable1(_Config) ->
    QName1 = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q1 = new_queue(QName1, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    ok = rabbit_db_queue:set(Q1),
    ok = rabbit_db_queue:set_dirty(Q2),
    ?assertEqual({ok, Q1}, rabbit_db_queue:get_durable(QName1)),
    ?assertEqual({error, not_found}, rabbit_db_queue:get_durable(QName2)),
    passed.

get_many_durable(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, get_many_durable1, [Config]).

get_many_durable1(_Config) ->
    QName1 = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q1 = new_queue(QName1, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    ok = rabbit_db_queue:set(Q1),
    ok = rabbit_db_queue:set_dirty(Q2),
    ?assertEqual([Q1], rabbit_db_queue:get_many_durable([QName1])),
    ?assertEqual([], rabbit_db_queue:get_many_durable([QName2])),
    passed.

update_durable(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, update_durable1, [Config]).

update_durable1(_Config) ->
    QName1 = rabbit_misc:r(?VHOST, queue, <<"test-queue1">>),
    QName2 = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    Q1 = new_queue(QName1, rabbit_classic_queue),
    Q2 = new_queue(QName2, rabbit_classic_queue),
    ?assertEqual(ok, rabbit_db_queue:set(Q1)),
    ?assertEqual(ok, rabbit_db_queue:set_dirty(Q2)),
    ?assertEqual(ok, rabbit_db_queue:update_durable(
                       fun(Q0) ->
                               amqqueue:set_policy(Q0, my_policy)
                       end,
                       fun(Q0) when ?is_amqqueue(Q0) -> true end)),
    {ok, Q0} = rabbit_db_queue:get_durable(QName1),
    ?assertMatch(my_policy, amqqueue:get_policy(Q0)),
    passed.

mark_local_durable_queues_stopped(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
               ?MODULE, mark_local_durable_queues_stopped1, [Config]).

mark_local_durable_queues_stopped1(_Config) ->
    DurableQName = rabbit_misc:r(?VHOST, queue, <<"test-queue1">>),
    TransientQName = rabbit_misc:r(?VHOST, queue, <<"test-queue2">>),
    DurableQ = new_queue(DurableQName, rabbit_classic_queue),
    TransientQ = new_queue(TransientQName, rabbit_classic_queue),
    %% Set Q1's pid to a dead process
    RecoverableQ = amqqueue:set_pid(DurableQ, spawn(fun() -> ok end)),
    ?assertEqual(ok, rabbit_db_queue:set(RecoverableQ)),
    ?assertEqual(ok, rabbit_db_queue:set_dirty(TransientQ)),
    ?assertEqual(ok, rabbit_amqqueue:mark_local_durable_queues_stopped(?VHOST)),
    {ok, StoppedQ} = rabbit_db_queue:get_durable(DurableQName),
    ?assertEqual(stopped, amqqueue:get_state(StoppedQ)),
    passed.

foreach_durable(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, foreach_durable1, [Config]).

foreach_durable1(_Config) ->
    QName1 = rabbit_misc:r(?VHOST, queue, <<"test-queue1">>),
    Q1 = new_queue(QName1, rabbit_classic_queue),
    ?assertEqual(ok, rabbit_db_queue:set(Q1)),
    ?assertEqual(ok, rabbit_db_queue:foreach(
                       fun(Q0) ->
                               rabbit_db_queue:delete(amqqueue:get_name(Q0), true)
                       end,
                       fun(Q0) when ?is_amqqueue(Q0) -> true end)),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(QName1)),
    ?assertEqual({error, not_found}, rabbit_db_queue:get_durable(QName1)),
    passed.

internal_delete(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, internal_delete1, [Config]).

internal_delete1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-queue">>),
    Q = new_queue(QName, rabbit_classic_queue),
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertEqual(ok, rabbit_db_queue:foreach(
                       fun(Q0) -> rabbit_db_queue:delete(amqqueue:get_name(Q0),
                                                         false) end,
                       fun(Q0) when ?is_amqqueue(Q0) -> true end)),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(QName)),
    ?assertEqual({error, not_found}, rabbit_db_queue:get_durable(QName)),
    passed.

retry_classic_queue_cleanup(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(
               Config, 0, ?MODULE, retry_classic_queue_cleanup1, [Config]).

retry_classic_queue_cleanup1(_Config) ->
    Name = rabbit_misc:r(?VHOST, queue, <<"retry-cleanup">>),
    Pid = spawn(fun() -> ok end),
    Q = new_queue(Name, rabbit_classic_queue, Pid),
    {created, Q} = rabbit_db_queue:create_or_get(Q),
    Cleanup = rabbit_classic_queue_cleanup,
    ok = sys:suspend(Cleanup),
    try
        ok = Cleanup:schedule(Name, Pid),
        ok = rabbit_khepri:fence(10_000),
        ok = khepri:stop(rabbit_khepri:get_store_id()),
        OldTimeout = application:get_env(khepri, default_timeout),
        ok = application:set_env(khepri, default_timeout, 1000),
        try
            ok = Cleanup:delete_records([{Name, Pid}]),
            ?assertNot(Cleanup:can_declare(Name))
        after
            ok = case OldTimeout of
                     {ok, T} -> application:set_env(khepri, default_timeout, T);
                     undefined -> application:unset_env(khepri, default_timeout)
                 end,
            ok = rabbit_khepri:setup()
        end,
        ?awaitMatch({ok, Q}, rabbit_db_queue:get(Name), 10_000)
    after
        ok = sys:resume(Cleanup)
    end,
    ?awaitMatch(true, Cleanup:can_declare(Name), 10_000),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(Name)),
    passed.

late_classic_queue_delete(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(
               Config, 0, ?MODULE, late_classic_queue_delete1, [Config]).

late_classic_queue_delete1(_Config) ->
    Name = rabbit_misc:r(?VHOST, queue, <<"late-delete">>),
    Pid = spawn(fun() -> ok end),
    Q = new_queue(Name, rabbit_classic_queue, Pid),
    {created, Q} = rabbit_db_queue:create_or_get(Q),
    XName = rabbit_misc:r(?VHOST, exchange, <<"late-delete-source">>),
    X = rabbit_exchange_decorator:set(
          #exchange{name = XName, type = direct, durable = true,
                    auto_delete = false}),
    {new, _} = rabbit_db_exchange:create_or_get(X),
    Binding = #binding{source = XName, key = <<"key">>, destination = Name},
    ok = rabbit_db_binding:create(Binding, fun(_, _) -> ok end),
    Cleanup = rabbit_classic_queue_cleanup,
    Store = rabbit_khepri:get_store_id(),
    OldTimeout = khepri_app:get_default_timeout(),
    Handler = test_rabbit_event_handler,
    ok = gen_event:add_handler(rabbit_event, Handler, []),
    try
        ok = sys:suspend(Store),
        try
            ok = application:set_env(khepri, default_timeout, 100),
            ok = Cleanup:delete_records([{Name, Pid}])
        after
            ok = application:set_env(khepri, default_timeout, OldTimeout),
            ok = sys:resume(Store)
        end,
        receive
            {ra_event, _, {applied, _}} = Reply -> Cleanup ! Reply
        after 10_000 ->
            ct:fail(no_delete_reply)
        end,
        ok = Cleanup:schedule(Name, Pid),
        ?awaitMatch(true, Cleanup:can_declare(Name), 10_000),
        ?assertEqual({error, not_found}, rabbit_db_queue:get(Name)),
        Events = gen_event:call(rabbit_event, Handler, events),
        ?assertEqual([Name],
                     [proplists:get_value(name, Props)
                      || #event{type = queue_deleted, props = Props}
                             <- Events]),
        Destinations = case rabbit_feature_flags:is_enabled(
                              tie_binding_to_dest_with_keep_while_cond) of
                           true -> [Name#resource.name];
                           false -> []
                       end,
        ?assertEqual(Destinations,
                     [proplists:get_value(destination_name, Props)
                      || #event{type = binding_deleted, props = Props}
                             <- Events])
    after
        gen_event:delete_handler(rabbit_event, Handler, [])
    end,
    passed.

delete_transient(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, delete_transient1, [Config]).

delete_transient1(_Config) ->
    QName = rabbit_misc:r(?VHOST, queue, <<"test-transient-queue">>),
    Q = new_transient_queue(QName, rabbit_classic_queue),
    XName = rabbit_misc:r(?VHOST, exchange, <<"test-exchange">>),
    X = rabbit_exchange_decorator:set(
          #exchange{name = XName, durable = true, auto_delete = false}),
    Binding = #binding{source = XName, key = <<"transient">>,
                       destination = QName, args = #{}},
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertMatch({new, #exchange{}}, rabbit_db_exchange:create_or_get(X)),
    ?assertEqual(ok, rabbit_db_binding:create(Binding, fun(_, _) -> ok end)),
    {QNames, DeletionsList} = rabbit_db_queue:delete_transient(fun(_) -> true end),
    ?assertEqual([QName], QNames),
    Deletions = lists:foldl(
                  fun rabbit_binding:combine_deletions/2,
                  rabbit_binding:new_deletions(), DeletionsList),
    ?assertMatch({#exchange{name = XName}, not_deleted, [#binding{destination = QName}]},
                 rabbit_binding:fetch_deletion(XName, Deletions)),
    ?assertEqual({error, not_found}, rabbit_db_queue:get(QName)),
    ?assertEqual([], rabbit_db_binding:get_all_for_source(XName)),
    passed.

delete_transient_auto_delete_source_v1(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(
               Config, 0, ?MODULE,
               delete_transient_auto_delete_source1, [Config, v1]).

delete_transient_auto_delete_source_v2(Config) ->
    Ret = rabbit_ct_broker_helpers:enable_feature_flag(
            Config, tie_binding_to_dest_with_keep_while_cond),
    case Ret of
        ok ->
            passed = rabbit_ct_broker_helpers:rpc(
                       Config, 0, ?MODULE,
                       delete_transient_auto_delete_source1,
                       [Config, v2]);
        {skip, _} = Skip ->
            Skip
    end.

delete_transient_auto_delete_source1(_Config, Version) ->
    case Version of
        v1 ->
            ?assertNot(
               rabbit_feature_flags:is_enabled(
                 tie_binding_to_dest_with_keep_while_cond));
        v2 ->
            ?assert(
               rabbit_feature_flags:is_enabled(
                 tie_binding_to_dest_with_keep_while_cond))
    end,
    %% `XName' is an auto-delete exchange whose only source binding routes
    %% to the transient queue. Deleting the queue must cascade into
    %% auto-deleting `XName' and report it, whether or not the `keep_while'
    %% condition drove the cascade.
    QName = rabbit_misc:r(?VHOST, queue, <<"test-transient-queue">>),
    Q = new_transient_queue(QName, rabbit_classic_queue),
    XName = rabbit_misc:r(?VHOST, exchange, <<"test-exchange">>),
    X = rabbit_exchange_decorator:set(
          #exchange{name = XName, durable = true, auto_delete = true}),
    Binding = #binding{source = XName, key = <<"transient">>,
                       destination = QName, args = #{}},
    ?assertEqual(ok, rabbit_db_queue:set(Q)),
    ?assertMatch({new, #exchange{}}, rabbit_db_exchange:create_or_get(X)),
    ?assertEqual(ok, rabbit_db_binding:create(Binding, fun(_, _) -> ok end)),
    {QNames, DeletionsList} = rabbit_db_queue:delete_transient(fun(_) -> true end),
    ?assertEqual([QName], QNames),
    Deletions = lists:foldl(
                  fun rabbit_binding:combine_deletions/2,
                  rabbit_binding:new_deletions(), DeletionsList),
    ?assertMatch({#exchange{name = XName}, deleted, [#binding{destination = QName}]},
                 rabbit_binding:fetch_deletion(XName, Deletions)),
    ?assertNot(rabbit_khepri:exists(
                 rabbit_db_queue:khepri_queue_path(QName))),
    ?assertNot(rabbit_khepri:exists(
                 rabbit_db_exchange:khepri_exchange_path(XName))),
    passed.

set_list(Qs) ->
    [?assertEqual(ok, rabbit_db_queue:set(Q)) || Q <- Qs].

new_queue(QName, Type) ->
    new_queue(QName, Type, none).

new_queue(#resource{virtual_host = VHost} = QName, Type, Pid) ->
    amqqueue:new(QName, Pid, true, false, none, [], VHost, #{}, Type).

new_exclusive_queue(#resource{virtual_host = VHost} = QName, Type, Owner) ->
    amqqueue:new(QName, none, true, false, Owner, [], VHost, #{}, Type).

new_transient_queue(#resource{virtual_host = VHost} = QName, Type) ->
    amqqueue:new(QName, none, false, false, none, [], VHost, #{}, Type).
