%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_queue_location).

-include("amqqueue.hrl").

-export([queue_leader_locators/0,
         select_leader_and_followers/2,
         select_placement/2,
         members/1,
         select_leader/2,
         master_locator_permitted/0]).

%% these are needed because of they are called with ?MODULE:
%% to allow mecking them in tests
-export([node/0,
         queues_per_node/2]).

-ifdef(TEST).
<<<<<<< HEAD
-export([select_members/7, leader_node/6, leader_locator/1]).
=======
-export([select_members/8, leader_node/7, leader_locator/1]).
>>>>>>> c264b87 (Quorum queues: pick a leader that can be elected in mixed-version clusters)
-endif.

-rabbit_deprecated_feature(
   {queue_master_locator,
    #{deprecation_phase => denied_by_default,
      messages =>
      #{when_permitted =>
        "queue-master-locator is deprecated. "
        "queue-leader-locator should be used instead (allowed values are 'client-local' and 'balanced')"}}
   }).

-define(QUEUE_LEADER_LOCATORS_DEPRECATED, [<<"random">>, <<"least-leaders">>, <<"min-masters">>]).
-define(QUEUE_LEADER_LOCATORS, [<<"client-local">>, <<"balanced">>] ++ ?QUEUE_LEADER_LOCATORS_DEPRECATED).
-define(QUEUE_COUNT_START_RANDOM_SELECTION, 1_000).

-type queue_leader_locator() :: binary().
-opaque placement() :: {local, node()} | #{members := [node(),...],
                                             leader_locator := queue_leader_locator(),
                                             running_nodes := [node(),...],
                                             queue_count := non_neg_integer(),
                                             queue_count_start_random := non_neg_integer(),
                                             get_queues := function()}.

-export_type([placement/0]).

-spec queue_leader_locators() ->
    [queue_leader_locator()].
queue_leader_locators() ->
    ?QUEUE_LEADER_LOCATORS.

-spec select_leader_and_followers(amqqueue:amqqueue(), pos_integer()) ->
    {Leader :: node(), Followers :: [node()]}.
select_leader_and_followers(Q, Size) ->
    Placement = select_placement(Q, Size),
    select_leader(members(Placement), Placement).

-spec select_placement(amqqueue:amqqueue(), pos_integer()) -> placement().
select_placement(Q, Size)
  when (?is_amqqueue_v2(Q)) andalso is_integer(Size) ->
    LeaderLocator = leader_locator(Q),
    QueueType = amqqueue:get_type(Q),
<<<<<<< HEAD
    do_select_leader_and_followers(Size, QueueType, LeaderLocator).

-spec do_select_leader_and_followers(pos_integer(), atom(), queue_leader_locator()) ->
    {Leader :: node(), Followers :: [node()]}.
do_select_leader_and_followers(1, _, <<"client-local">>) ->
    %% optimisation for classic queues
    {?MODULE:node(), []};
do_select_leader_and_followers(Size, QueueType, LeaderLocator) ->
=======
    PlacementTagKey = case QueueType of
        rabbit_quorum_queue -> placement_tag_key(Q);
        _ -> undefined
    end,
    do_select_placement(Size, QueueType, LeaderLocator, PlacementTagKey).

-spec do_select_placement(pos_integer(), atom(), queue_leader_locator(),
                          binary() | undefined) -> placement().
do_select_placement(1, _, <<"client-local">>, _) ->
    %% Optimisation for classic queues.
    {local, ?MODULE:node()};
do_select_placement(Size, QueueType, LeaderLocator, PlacementTagKey) ->
>>>>>>> c264b87 (Quorum queues: pick a leader that can be elected in mixed-version clusters)
    AllNodes = rabbit_nodes:list_members(),
    RunningNodes = rabbit_nodes:filter_running(AllNodes),
    true = lists:member(?MODULE:node(), AllNodes),
    GetQueues0 = get_queues_for_type(QueueType),
    %% TODO do we always need the queue count? it can be expensive, check if it can be skipped!
    %% for example, for random
    QueueCount = rabbit_amqqueue:count(),
    QueueCountStartRandom = application:get_env(rabbit, queue_count_start_random_selection,
                                                ?QUEUE_COUNT_START_RANDOM_SELECTION),
    {Members, GetQueues} = select_members(Size, QueueType, AllNodes, RunningNodes,
<<<<<<< HEAD
                                            QueueCount, QueueCountStartRandom, GetQueues0),
=======
                                          QueueCount, QueueCountStartRandom, GetQueues0,
                                          PlacementTagKey),
    #{members => Members,
      leader_locator => LeaderLocator,
      running_nodes => RunningNodes,
      queue_count => QueueCount,
      queue_count_start_random => QueueCountStartRandom,
      get_queues => GetQueues}.

-spec members(placement()) -> [node(),...].
members({local, Node}) ->
    [Node];
members(#{members := Members}) ->
    Members.

-spec select_leader([node()], placement()) ->
    {Leader :: node(), Followers :: [node()]}.
select_leader(_ElectableNodes, {local, Node}) ->
    {Node, []};
select_leader(ElectableNodes, #{members := Members,
                                leader_locator := LeaderLocator,
                                running_nodes := RunningNodes,
                                queue_count := QueueCount,
                                queue_count_start_random := QueueCountStartRandom,
                                get_queues := GetQueues}) ->
>>>>>>> c264b87 (Quorum queues: pick a leader that can be elected in mixed-version clusters)
    Leader = leader_node(LeaderLocator, Members, RunningNodes,
                         non_empty_or([N || N <- Members, lists:member(N, ElectableNodes)],
                                      Members),
                         QueueCount, QueueCountStartRandom, GetQueues),
    Followers = lists:delete(Leader, Members),
    {Leader, Followers}.

-spec leader_locator(amqqueue:amqqueue()) ->
    queue_leader_locator().
leader_locator(Q) ->
    L = case rabbit_queue_type_util:args_policy_lookup(
               <<"queue-leader-locator">>,
               fun (PolVal, _ArgVal) -> PolVal end,
               Q) of
            undefined ->
                case rabbit_queue_type_util:args_policy_lookup(
                           <<"queue-master-locator">>,
                           fun (PolVal, _ArgVal) -> PolVal end,
                           Q) of
                    undefined ->
                        application:get_env(rabbit, queue_leader_locator, undefined);
                    Val ->
                        Val
                end;
            Val ->
                Val
        end,
    leader_locator0(L).

leader_locator0(<<"client-local">>) ->
    <<"client-local">>;
leader_locator0(<<"balanced">>) ->
    <<"balanced">>;
%% 'random', 'least-leaders' and 'min-masters' are deprecated
leader_locator0(<<"random">>) ->
    <<"balanced">>;
leader_locator0(<<"least-leaders">>) ->
    <<"balanced">>;
leader_locator0(<<"min-masters">>) ->
    <<"balanced">>;
leader_locator0(_) ->
    %% default
    <<"client-local">>.

<<<<<<< HEAD
%% TODO: allow dispatching by queue type
=======
-type placement_strategy() :: classic | az | random | balanced.

%% Determine the member placement strategy from the queue type, size, queue count and tag.
-spec placement_strategy(rabbit_queue_type:queue_type(), pos_integer(),
                          non_neg_integer(), non_neg_integer(), binary() | undefined) ->
    placement_strategy().
placement_strategy(rabbit_classic_queue, 1, _, _, _) ->
    %% Classic queues declare a single member; the leader is chosen later by `leader_node/7`.
    classic;
placement_strategy(_, _, _, _, TagKey) when is_binary(TagKey) ->
    %% Quorum queues with a placement tag: use the configured placement module.
    az;
placement_strategy(_, _, QueueCount, QueueCountStartRandom, _)
  when QueueCount >= QueueCountStartRandom ->
    %% Quorum queues and streams above the queue-count threshold: random placement.
    %% Counting members per node is expensive so random is good enough at scale.
    random;
placement_strategy(_, _, _, _, _) ->
    %% Quorum queues and streams below the threshold: balance across the least-loaded nodes.
    balanced.

>>>>>>> c264b87 (Quorum queues: pick a leader that can be elected in mixed-version clusters)
-spec select_members(pos_integer(), rabbit_queue_type:queue_type(), [node(),...], [node(),...],
                      non_neg_integer(), non_neg_integer(), function()) ->
    {[node(),...], function()}.
select_members(Size, _, AllNodes, _, _, _, Fun)
  when length(AllNodes) =< Size ->
    {AllNodes, Fun};
%% Classic queues: above the threshold, pick a random node
%% For classic queues, when there's a lot of queues, if we knew that the
%% distribution of queues between nodes is relatively even, it'd be better
%% to declare this queue locally rather than randomly. However, currently,
%% counting queues on each node is relatively expensive. Users can use
%% the client-local strategy if they know their connections are well balanced
select_members(1, rabbit_classic_queue, _, RunningNodes, _, _, GetQueues) ->
    {RunningNodes, GetQueues};
%% Quorum queues and streams
%% Select nodes in the following order:
%% 1.   Local node to have data locality for declaring client.
%% 2.   Running nodes.
%% 3.1. If there are many queues: Randomly to avoid expensive calculation of counting members
%%      per node. Random replica selection is good enough for most use cases.
%% 3.2. If there are few queues: Nodes with least members to have a "balanced" RabbitMQ cluster.
select_members(Size, _, AllNodes, RunningNodes, QueueCount, QueueCountStartRandom, GetQueues)
  when QueueCount >= QueueCountStartRandom ->
    L0 = shuffle(lists:delete(?MODULE:node(), AllNodes)),
    L1 = lists:sort(fun(X, _Y) ->
                            lists:member(X, RunningNodes)
                    end, L0),
    {L, _} = lists:split(Size - 1, L1),
    {[?MODULE:node() | L], GetQueues};
select_members(Size, _, AllNodes, RunningNodes, _, _, GetQueues) ->
    Counters0 = maps:from_list([{N, 0} || N <- lists:delete(?MODULE:node(), AllNodes)]),
    Queues = GetQueues(),
    Counters = lists:foldl(fun(Q, Acc) ->
                                   Nodes = rabbit_queue_type:get_nodes(Q),
                                   lists:foldl(fun(N, A)
                                                     when is_map_key(N, A) ->
                                                       maps:update_with(N, fun(C) -> C+1 end, A);
                                                  (_, A) ->
                                                       A
                                               end, Acc, Nodes)
                           end, Counters0, Queues),
    L0 = maps:to_list(Counters),
    L1 = lists:sort(fun({N0, C0}, {N1, C1}) ->
                            case {lists:member(N0, RunningNodes),
                                  lists:member(N1, RunningNodes)} of
                                {true, false} ->
                                    true;
                                {false, true} ->
                                    false;
                                _ ->
                                    C0 =< C1
                            end
                    end, L0),
    {L2, _} = lists:split(Size - 1, L1),
    L = lists:map(fun({N, _}) -> N end, L2),
    {[?MODULE:node() | L], fun() -> Queues end}.

-spec leader_node(queue_leader_locator(), [node(),...], [node(),...],
                  [node(),...], non_neg_integer(), non_neg_integer(),
                  function()) ->
    node().
<<<<<<< HEAD
leader_node(<<"client-local">>, _, _, _, _, _) ->
    ?MODULE:node();
leader_node(<<"balanced">>, Nodes0, RunningNodes, QueueCount, QueueCountStartRandom, _)
=======
leader_node(<<"client-local">>, Nodes, RunningNodes, ElectableNodes, QueueCount, QueueCountStartRandom, GetQueues) ->
    case lists:member(?MODULE:node(), ElectableNodes) of
        true  -> ?MODULE:node();
        false -> leader_node(<<"balanced">>, Nodes, RunningNodes, ElectableNodes,
                             QueueCount, QueueCountStartRandom, GetQueues)
    end;
leader_node(<<"balanced">>, Nodes0, RunningNodes, ElectableNodes, QueueCount, QueueCountStartRandom, _)
>>>>>>> c264b87 (Quorum queues: pick a leader that can be elected in mixed-version clusters)
  when QueueCount >= QueueCountStartRandom ->
    Nodes = potential_leaders(Nodes0, RunningNodes, ElectableNodes),
    lists:nth(rand:uniform(length(Nodes)), Nodes);
leader_node(<<"balanced">>, Members0, RunningNodes, ElectableNodes, _, _, GetQueues)
  when is_function(GetQueues, 0) ->
    Members = potential_leaders(Members0, RunningNodes, ElectableNodes),
    Counters = ?MODULE:queues_per_node(Members, GetQueues),
    {Node, _} = hd(lists:keysort(2, maps:to_list(Counters))),
    Node.

potential_leaders(Members, RunningNodes, ElectableNodes) ->
    Running = non_empty_or([N || N <- Members, lists:member(N, RunningNodes)],
                           Members),
    Candidates = non_empty_or([N || N <- Running, lists:member(N, ElectableNodes)],
                              Running),
    non_empty_or(rabbit_maintenance:filter_out_drained_nodes_local_read(Candidates),
                 Candidates).

non_empty_or([], Default) ->
    Default;
non_empty_or(Nodes, _Default) ->
    Nodes.

%% Return a function so that queues are fetched lazily (i.e. only when needed,
%% and at most once when no amqqueue migration is going on).
get_queues_for_type(QueueType) ->
    fun () -> rabbit_amqqueue:list_by_type(QueueType) end.

shuffle(L0) when is_list(L0) ->
    L1 = lists:map(fun(E) -> {rand:uniform(), E} end, L0),
    L = lists:keysort(1, L1),
    lists:map(fun({_, E}) -> E end, L).

queues_per_node(Nodes, GetQueues) ->
    Counters0 = maps:from_list([{N, 0} || N <- Nodes]),
    lists:foldl(fun(Q, Acc) ->
                        case amqqueue:get_pid(Q) of
                            {RaName, LeaderNode} %% quorum queues
                              when is_atom(RaName), is_atom(LeaderNode), is_map_key(LeaderNode, Acc) ->
                                maps:update_with(LeaderNode, fun(C) -> C+1 end, Acc);
                            Pid %% classic queues and streams
                              when is_pid(Pid), is_map_key(node(Pid), Acc) ->
                                maps:update_with(node(Pid), fun(C) -> C+1 end, Acc);
                            _ ->
                                Acc
                        end
                end, Counters0, GetQueues()).

%% for unit testing
-spec node() -> node().
node() -> erlang:node().

master_locator_permitted() ->
    rabbit_deprecated_features:is_permitted(queue_master_locator).
