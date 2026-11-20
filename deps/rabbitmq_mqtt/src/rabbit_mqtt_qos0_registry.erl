%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% Stores the QoS 0 subscriptions of MQTT sessions with a Session Expiry
%% Interval of 0 in memory instead of the metadata store.
%%
%% Each node stores the subscriptions of its own connections, and tells the
%% registries on the other nodes which topic filters have at least one
%% subscriber on it. The replication is based on the protocol of `pg': each
%% registry sends its full state to every peer that requests it, then its
%% changes. Every entry has one writer, the node that owns the connection.

-module(rabbit_mqtt_qos0_registry).
-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include("rabbit_mqtt.hrl").

-export([start_link/0,
         subscribe/2,
         unsubscribe/2,
         route/2,
         deliver/3,
         deliver_local/4,
         check_exchanges/0,
         await_peers/1,
         info/0]).

-export([init/1,
         handle_call/3,
         handle_cast/2,
         handle_info/2,
         format_status/1]).

-define(PROTOCOL_VERSION, 1).

%% Local subscriptions.
-define(EXACT, rabbit_mqtt_qos0_exact).
-define(TRIE, rabbit_mqtt_qos0_trie).
-define(TRIE_BINDINGS, rabbit_mqtt_qos0_trie_bindings).
-define(FILTERS, rabbit_mqtt_qos0_filters).
-define(WILDCARDS, rabbit_mqtt_qos0_wildcards).
-define(PIDS, rabbit_mqtt_qos0_pids).
-define(PID_FILTERS, rabbit_mqtt_qos0_pid_filters).
%% Readers find the ID of each peer here. The filters of all peers are in one
%% `bag' of exact filters and one trie of wildcard filters, both with peer IDs,
%% so that a route reads them once, however many peers there are.
-define(PEERS, rabbit_mqtt_qos0_peers).
-define(REMOTE_EXACT, rabbit_mqtt_qos0_remote_exact).
-define(REMOTE_TRIE, rabbit_mqtt_qos0_remote_trie).
-define(REMOTE_TRIE_BINDINGS, rabbit_mqtt_qos0_remote_trie_bindings).
-define(REMOTE_WILDCARDS, rabbit_mqtt_qos0_remote_wildcards).

-define(QUEUE_NAME, <<"amq.rabbitmq.mqtt-qos0">>).
-define(BATCH_SIZE, 1000).
-define(SYNC_CHUNK_SIZE, 5000).
-define(CLEANUP_CHUNK_SIZE, 2000).
-define(SELECT_LIMIT, 1000).
-define(CHECK_INTERVAL, 30_000).
-define(CP_STAR_HASH, cp_star_hash).

-type xsrc() :: rabbit_topic_trie:xsrc().
-type filter() :: {xsrc(), rabbit_types:binding_key()}.
-type op() :: add | remove.
%% The subscribers of a binding key are the keys `{Prefix, BindingKey, Pid}'
%% of a table.
-type subscribers() :: {ets:tab(), xsrc() | rabbit_topic_trie:node_id(),
                        rabbit_types:binding_key()}.

-record(peer, {pid :: pid(),
               %% Marks the peer's filters in the remote tables. Each sync gets
               %% a new ID, and routing ignores IDs that are not in `?PEERS'.
               id :: integer(),
               %% The peer's filters in the remote tables.
               exact :: ets:tid(),
               wildcards :: ets:tid(),
               relay_pool_size :: pos_integer(),
               %% Identifies the sync of the local state to the peer.
               sync_ref :: undefined | reference(),
               %% Identifies the full state that this entry requests.
               request_ref :: reference(),
               %% Progress of the peer's sync of its state to this node.
               sync = waiting :: waiting | started | done,
               sync_started_at :: undefined | integer(),
               sync_filters = 0 :: non_neg_integer()}).

-record(qos0_route, {xsrc :: xsrc(),
                     local :: boolean(),
                     peers :: [{node(), RelayPoolSize :: pos_integer()}]}).

-record(state, {cluster_id :: binary(),
                relay_pool_size :: pos_integer(),
                peers = #{} :: #{node() => #peer{}},
                pending = #{} :: #{filter() => op()},
                %% Number of local filters per exchange.
                exchanges = #{} :: #{xsrc() => pos_integer()},
                %% Pids of connections that went down but whose
                %% subscriptions are not yet deleted.
                backlog = queue:new() :: queue:queue(pid()),
                %% IDs and filters of peers that went down or synced again,
                %% whose filters are not yet deleted from the remote tables.
                stale_peers = queue:new() :: queue:queue({integer(), ets:tid(), ets:tid()}),
                calls = 0 :: non_neg_integer()}).

-opaque route_data() :: #qos0_route{}.
-export_type([route_data/0]).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% Called by the connection process.
-spec subscribe(rabbit_exchange:name(), rabbit_types:binding_key()) -> ok.
subscribe(XName, BindingKey) ->
    gen_server:call(?MODULE, {subscribe, self(), xsrc(XName), BindingKey}, infinity).

-spec unsubscribe(rabbit_exchange:name(), rabbit_types:binding_key()) -> ok.
unsubscribe(XName, BindingKey) ->
    gen_server:call(?MODULE, {unsubscribe, self(), xsrc(XName), BindingKey}, infinity).

%% Called by `rabbit_exchange_type_topic:route/3' in the publishing process.
-spec route(rabbit_exchange:name(), [rabbit_types:routing_key()]) ->
    [{rabbit_amqqueue:name(), #{target := amqqueue:target()}}].
route(#resource{virtual_host = VHost} = XName, RoutingKeys) ->
    XSrc = xsrc(XName),
    try
        Peers = ets:lookup_element(?PEERS, peers, 2),
        RemoteWildcards = Peers =/= [] andalso
                          ets:lookup_element(?REMOTE_WILDCARDS, XSrc, 2, 0) > 0,
        LocalWildcards = local_wildcards(XSrc),
        Words = case LocalWildcards orelse RemoteWildcards of
                    true ->
                        [rabbit_db_topic_exchange:split_topic_key_binary(RK)
                         || RK <- RoutingKeys];
                    false ->
                        []
                end,
        Local = lists:any(fun(RKey) -> has_exact(XSrc, RKey) end, RoutingKeys) orelse
                (LocalWildcards andalso any_match(?TRIE, ?TRIE_BINDINGS, XSrc, Words)),
        RoutePeers = route_peers(XSrc, RoutingKeys, Words, RemoteWildcards, Peers),
        case Local =:= false andalso RoutePeers =:= [] of
            true ->
                [];
            false ->
                QName = #resource{virtual_host = VHost,
                                  kind = queue,
                                  name = ?QUEUE_NAME},
                Route = #qos0_route{xsrc = XSrc,
                                    local = Local,
                                    peers = RoutePeers},
                Target = amqqueue:new_target(QName, {?QUEUE_TYPE_QOS_0, none, none}, Route),
                [{QName, #{target => Target}}]
        end
    catch error:badarg ->
              %% The registry is not running.
              []
    end.

%% Called by `rabbit_mqtt_qos0_queue:deliver/3' in the publishing process.
-spec deliver(route_data(), mc:state(), rabbit_queue_type:delivery_options()) -> ok.
deliver(#qos0_route{xsrc = XSrc,
                    local = Local,
                    peers = Peers}, Msg, Options) ->
    case Peers of
        [] -> ok;
        _ -> send_to_peers(Peers, {deliver, self(), XSrc, Msg})
    end,
    case Local of
        true ->
            NoLocal = maps:get(mqtt_no_local, Options, #{}),
            deliver_local(XSrc, mc:routing_keys(Msg), Msg, NoLocal);
        false ->
            ok
    end.

%% Sends the message to every local connection with a matching subscription.
%% `self()' does not receive the message for binding keys in `NoLocal'.
-spec deliver_local(xsrc(), [rabbit_types:routing_key()], mc:state(),
                    #{rabbit_types:binding_key() => true}) -> ok.
deliver_local(XSrc, RKeys, Msg, NoLocal) ->
    try deliver_local0(XSrc, RKeys, Msg, NoLocal)
    catch error:badarg ->
              %% The registry is not running.
              ok
    end.

deliver_local0(XSrc, [RKey] = RKeys, Msg, NoLocal) ->
    case wildcard_subscribers(XSrc, RKeys) of
        [] ->
            deliver_to_one({?EXACT, XSrc, RKey}, Msg, NoLocal);
        Wildcards ->
            deliver_to(exact_subscribers(XSrc, RKeys) ++ Wildcards, Msg, NoLocal)
    end;
deliver_local0(XSrc, RKeys, Msg, NoLocal) ->
    Subscribers = exact_subscribers(XSrc, RKeys) ++ wildcard_subscribers(XSrc, RKeys),
    deliver_to(lists:usort(Subscribers), Msg, NoLocal).

%% Closes the local connections subscribed to an exchange whose decorators
%% need stored bindings, for example because of a federation policy.
-spec check_exchanges() -> ok.
check_exchanges() ->
    gen_server:call(?MODULE, check_exchanges, infinity).

-spec info() -> map().
info() ->
    gen_server:call(?MODULE, info, infinity).

%% Waits until the registries on the other cluster members are discovered,
%% and every peer has sent its full state.
-spec await_peers(non_neg_integer()) -> ok.
await_peers(Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    Connected = nodes(),
    Nodes = [N || N <- rabbit_nodes:list_members(), lists:member(N, Connected)],
    Results = erpc:multicall(Nodes, erlang, whereis, [?MODULE], Timeout),
    Registries = [N || {N, {ok, Pid}} <- lists:zip(Nodes, Results), is_pid(Pid)],
    await_peers0(Registries, Deadline, Timeout).

await_peers0(Undiscovered0, Deadline, Timeout) ->
    Peers = ets:lookup_element(?PEERS, peers, 2),
    Undiscovered = Undiscovered0 -- [N || {N, _, _, _} <- Peers],
    case Undiscovered ++ [N || {N, _, _, Sync} <- Peers, Sync =/= done] of
        [] ->
            ok;
        Missing ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(10),
                    await_peers0(Undiscovered, Deadline, Timeout);
                false ->
                    ?LOG_WARNING("MQTT QoS 0 registry didn't receive the topic filters "
                                 "of the registries on ~tp within ~b ms", [Missing, Timeout]),
                    ok
            end
    end.

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init([]) ->
    process_flag(message_queue_data, off_heap),
    Shared = [named_table, protected, {read_concurrency, true}],
    Own = [named_table, protected],
    _ = ets:new(?EXACT, [ordered_set | Shared]),
    _ = ets:new(?TRIE, [set | Shared]),
    _ = ets:new(?TRIE_BINDINGS, [ordered_set | Shared]),
    _ = ets:new(?WILDCARDS, [set | Shared]),
    _ = ets:new(?PEERS, [set | Shared]),
    _ = ets:new(?REMOTE_EXACT, [bag | Shared]),
    _ = ets:new(?REMOTE_TRIE, [set | Shared]),
    _ = ets:new(?REMOTE_TRIE_BINDINGS, [ordered_set | Shared]),
    _ = ets:new(?REMOTE_WILDCARDS, [set | Shared]),
    _ = ets:new(?FILTERS, [ordered_set | Own]),
    _ = ets:new(?PIDS, [set | Own]),
    _ = ets:new(?PID_FILTERS, [ordered_set | Own]),
    ets:insert(?PEERS, {peers, []}),
    ok = rabbit_mqtt_qos0_metrics:reset_subscriptions(),
    State = #state{cluster_id = rabbit_nodes:persistent_cluster_id(),
                   relay_pool_size = rabbit_mqtt_qos0_relay:pool_size()},
    ok = net_kernel:monitor_nodes(true),
    lists:foreach(fun(Node) -> announce(Node, State) end, nodes()),
    {ok, XNameBin} = application:get_env(?APP_NAME, exchange),
    ok = rabbit_exchange_type_topic:set_route_extension(?MODULE, XNameBin),
    _ = erlang:send_after(?CHECK_INTERVAL, self(), check),
    {ok, State}.

handle_call({subscribe, Pid, XSrc, BindingKey}, _From, State) ->
    _ = case ets:insert_new(?PIDS, {Pid}) of
            true -> erlang:monitor(process, Pid);
            false -> ok
        end,
    reply(ok, add(Pid, XSrc, BindingKey, State));
handle_call({unsubscribe, Pid, XSrc, BindingKey}, _From, State) ->
    reply(ok, remove(Pid, XSrc, BindingKey, State));
handle_call(check_exchanges, _From, State) ->
    check_exchanges(State),
    reply(ok, State);
handle_call(info, _From, State) ->
    reply(info(State), State);
%% A restart of the registry closes the connections of all its subscribers,
%% so unexpected requests are not a reason to stop.
handle_call(Request, _From, State) ->
    ?LOG_WARNING("MQTT QoS 0 registry received unexpected call: ~tp", [Request]),
    reply({error, {unexpected_call, Request}}, State).

handle_cast(Msg, State) ->
    ?LOG_WARNING("MQTT QoS 0 registry received unexpected cast: ~tp", [Msg]),
    noreply(State).

handle_info({'DOWN', _MRef, process, Pid, _Reason}, State = #state{backlog = Backlog})
  when node(Pid) =:= node() ->
    noreply(State#state{backlog = queue:in(Pid, Backlog)});
handle_info({'DOWN', _MRef, process, Pid, Reason}, State) ->
    noreply(peer_down(Pid, Reason, State));
handle_info({nodeup, Node}, State) ->
    announce(Node, State),
    noreply(State);
handle_info({nodedown, _Node}, State) ->
    noreply(State);
handle_info({discover, Pid, ?PROTOCOL_VERSION, #{cluster_id := ClusterId,
                                                 relay_pool_size := PoolSize,
                                                 reply := Reply,
                                                 request_sync := RequestSync}},
            State0)
  when is_pid(Pid) andalso node(Pid) =/= node() andalso
       is_integer(PoolSize) andalso PoolSize > 0 andalso
       PoolSize =< ?QOS0_RELAY_MAX_POOL_SIZE andalso
       is_boolean(Reply) andalso
       (RequestSync =:= false orelse is_reference(RequestSync)) ->
    State = case State0 of
                #state{cluster_id = ClusterId} -> State0;
                _ -> refresh_cluster_id(State0)
            end,
    case State of
        #state{cluster_id = ClusterId} ->
            noreply(discovered(Pid, PoolSize, Reply, RequestSync, State));
        _ ->
            ignore_discover(Pid, "it belongs to another cluster"),
            noreply(State)
    end;
handle_info({discover, Pid, Vsn, Info}, State) when is_pid(Pid) ->
    ignore_discover(Pid, ignore_reason(Vsn, Info)),
    noreply(State);
handle_info({sync_start, Pid, RequestRef}, State) ->
    noreply(handle_sync_start(Pid, RequestRef, State));
handle_info({sync, Pid, Filters, Continue}, State) ->
    noreply(handle_sync(Pid, Filters, Continue, State));
handle_info({update, Pid, Ops}, State) ->
    noreply(handle_update(Pid, Ops, State));
handle_info({continue_sync, Pid, Ref, Continuation}, State) ->
    noreply(continue_sync(Pid, Ref, Continuation, State));
handle_info(check, State0) ->
    State = refresh_cluster_id(State0),
    check_exchanges(State),
    _ = erlang:send_after(?CHECK_INTERVAL, self(), check),
    noreply(State);
handle_info(timeout, State0) ->
    State1 = flush(State0),
    State = cleanup_peers(?CLEANUP_CHUNK_SIZE, cleanup(?CLEANUP_CHUNK_SIZE, State1)),
    noreply(State);
handle_info(Info, State) ->
    ?LOG_DEBUG("MQTT QoS 0 registry received unexpected message: ~tp", [Info]),
    noreply(State).

format_status(Status) ->
    maps:update_with(
      state,
      fun(#state{peers = Peers,
                 pending = Pending,
                 backlog = Backlog,
                 stale_peers = Stale,
                 relay_pool_size = PoolSize}) ->
              #{peers => maps:keys(Peers),
                pending_updates => map_size(Pending),
                cleanup_backlog => queue:len(Backlog),
                peer_cleanup_backlog => queue:len(Stale),
                relay_pool_size => PoolSize};
         (Other) ->
              Other
      end, Status).

%%%===================================================================
%%% Local subscriptions
%%%===================================================================

add(Pid, XSrc, BKey, State) ->
    IsExact = is_exact(BKey),
    New = case IsExact of
              true ->
                  ets:insert_new(?EXACT, {{XSrc, BKey, Pid}});
              false ->
                  rabbit_topic_trie:insert(?TRIE, ?TRIE_BINDINGS, XSrc, BKey, Pid)
          end,
    case New of
        true ->
            ets:insert(?PID_FILTERS, {{Pid, XSrc, BKey}}),
            ok = rabbit_mqtt_qos0_metrics:add_subscriptions(1),
            Filter = {XSrc, BKey},
            case ets:update_counter(?FILTERS, Filter, 1, {Filter, 0}) of
                1 ->
                    _ = IsExact orelse ets:update_counter(?WILDCARDS, XSrc, 1, {XSrc, 0}),
                    Xs = maps:update_with(XSrc, fun(N) -> N + 1 end, 1,
                                          State#state.exchanges),
                    pending(add, Filter, State#state{exchanges = Xs});
                _ ->
                    State
            end;
        false ->
            State
    end.

remove(Pid, XSrc, BKey, State) ->
    IsExact = is_exact(BKey),
    Deleted = case IsExact of
                  true ->
                      ets:take(?EXACT, {XSrc, BKey, Pid}) =/= [];
                  false ->
                      rabbit_topic_trie:delete(?TRIE, ?TRIE_BINDINGS, XSrc, BKey, Pid)
              end,
    case Deleted of
        true ->
            ets:delete(?PID_FILTERS, {Pid, XSrc, BKey}),
            ok = rabbit_mqtt_qos0_metrics:add_subscriptions(-1),
            Filter = {XSrc, BKey},
            case ets:update_counter(?FILTERS, Filter, -1) of
                0 ->
                    ets:delete(?FILTERS, Filter),
                    _ = IsExact orelse decrement_wildcards(XSrc),
                    Xs = case State#state.exchanges of
                             #{XSrc := 1} = Xs0 -> maps:remove(XSrc, Xs0);
                             #{XSrc := N} = Xs0 -> Xs0#{XSrc := N - 1}
                         end,
                    pending(remove, Filter, State#state{exchanges = Xs});
                _ ->
                    State
            end;
        false ->
            State
    end.

decrement_wildcards(XSrc) ->
    case ets:update_counter(?WILDCARDS, XSrc, -1) of
        0 -> ets:delete(?WILDCARDS, XSrc);
        _ -> true
    end.

check_exchanges(#state{exchanges = Xs}) ->
    maps:foreach(
      fun({VHost, XNameBin} = XSrc, _) ->
              XName = rabbit_misc:r(VHost, exchange, XNameBin),
              case rabbit_exchange:lookup(XName) of
                  {ok, X} ->
                      case rabbit_exchange_decorator:needs_stored_bindings(X) of
                          true -> close_connections(XSrc, XName);
                          false -> ok
                      end;
                  {error, not_found} ->
                      ok
              end
      end, Xs).

close_connections(XSrc, XName) ->
    Pids = lists:usort(ets:select(?PID_FILTERS, [{{{'$1', XSrc, '_'}}, [], ['$1']}])),
    ?LOG_WARNING("MQTT QoS 0 registry closes ~b connection(s) subscribed to ~ts, "
                 "because the exchange needs stored bindings, for example for exchange "
                 "federation. After they reconnect, their QoS 0 subscriptions are stored "
                 "as bindings",
                 [length(Pids), rabbit_misc:rs(XName)]),
    lists:foreach(fun(Pid) ->
                          gen_server:cast(Pid, {close_connection, exchange_needs_stored_bindings})
                  end, Pids).

%% Deletes up to `N' subscriptions of connections that went down. This runs
%% when the mailbox is empty, or after a number of calls, so that subscribes
%% are not delayed by the clean up of many connections or of a connection with
%% many filters.
cleanup(0, State) ->
    State;
cleanup(N, State = #state{backlog = Backlog}) ->
    case queue:peek(Backlog) of
        {value, Pid} ->
            MatchSpec = [{{{Pid, '$1', '$2'}}, [], [{{'$1', '$2'}}]}],
            Filters = case ets:select(?PID_FILTERS, MatchSpec, N) of
                          {Fs, _Continuation} -> Fs;
                          '$end_of_table' -> []
                      end,
            State1 = lists:foldl(fun({XSrc, BKey}, S) ->
                                         remove(Pid, XSrc, BKey, S)
                                 end, State, Filters),
            case length(Filters) < N of
                true ->
                    ets:delete(?PIDS, Pid),
                    cleanup(N - max(1, length(Filters)),
                            State1#state{backlog = queue:drop(Backlog)});
                false ->
                    State1
            end;
        empty ->
            State
    end.

%%%===================================================================
%%% Replication
%%%===================================================================

announce(Node, State) ->
    send_discover(Node, false, State).

send_discover(Node, Reply, #state{cluster_id = ClusterId,
                                  relay_pool_size = PoolSize,
                                  peers = Peers}) ->
    RequestSync = case Peers of
                      #{Node := #peer{sync = done}} -> false;
                      #{Node := #peer{request_ref = RequestRef}} -> RequestRef;
                      _ -> false
                  end,
    Info = #{cluster_id => ClusterId,
             relay_pool_size => PoolSize,
             reply => Reply,
             request_sync => RequestSync},
    _ = erlang:send({?MODULE, Node}, {discover, self(), ?PROTOCOL_VERSION, Info}, [noconnect]),
    ok.

%% A registry answers every discover except a reply from a peer it already
%% knows, so both know each other after an announce. Each discover requests
%% the full state of the receiver while the sender's entry for it isn't synced.
discovered(Pid, PoolSize, Reply, RequestSync, State0) ->
    Node = node(Pid),
    {Known, State1} = case State0 of
                          #state{peers = #{Node := #peer{pid = Pid}}} -> {true, State0};
                          _ -> {false, add_peer(Pid, PoolSize, State0)}
                      end,
    State = case RequestSync of
                false -> State1;
                RequestRef -> start_sync(Node, RequestRef, State1)
            end,
    case Reply andalso Known of
        true -> ok;
        false -> send_discover(Node, true, State)
    end,
    State.

add_peer(Pid, PoolSize, State0) ->
    Node = node(Pid),
    %% A peer that restarted can be discovered before its `DOWN' message
    %% arrives.
    State1 = #state{peers = Peers} = drop_peer(Node, State0),
    _ = erlang:monitor(process, Pid),
    Peer = #peer{pid = Pid,
                 id = erlang:unique_integer(),
                 exact = new_peer_filters(),
                 wildcards = new_peer_filters(),
                 relay_pool_size = PoolSize,
                 request_ref = make_ref()},
    State = State1#state{peers = Peers#{Node => Peer}},
    write_peers(State),
    ?LOG_INFO("MQTT QoS 0 registry discovered peer ~tp on node ~ts", [Pid, Node]),
    State.

%% Neither registry routes to the other, so publishers on each node don't
%% reach the QoS 0 subscribers on the other.
ignore_discover(Pid, Reason) ->
    ?LOG_WARNING("MQTT QoS 0 registry ignores the registry ~tp on node ~ts: ~ts",
                 [Pid, node(Pid), Reason]).

ignore_reason(Vsn, _) when Vsn =/= ?PROTOCOL_VERSION ->
    io_lib:format("protocol version ~tp is not supported", [Vsn]);
ignore_reason(_, Info) ->
    io_lib:format("invalid properties ~tp", [Info]).

%% A registry can read the cluster ID before the node has the ID that a new
%% cluster settles on, or an operator can change it.
refresh_cluster_id(State0 = #state{cluster_id = Old}) ->
    case rabbit_nodes:persistent_cluster_id() of
        Old ->
            State0;
        New ->
            ?LOG_INFO("MQTT QoS 0 registry uses the new cluster ID ~ts", [New]),
            State = State0#state{cluster_id = New},
            lists:foreach(fun(Node) -> announce(Node, State) end, nodes()),
            State
    end.

peer_down(Pid, Reason, State = #state{peers = Peers}) ->
    Node = node(Pid),
    case Peers of
        #{Node := #peer{pid = Pid}} ->
            ?LOG_INFO("MQTT QoS 0 registry lost peer ~tp on node ~ts: ~tp",
                      [Pid, Node, Reason]),
            drop_peer(Node, State);
        _ ->
            State
    end.

drop_peer(Node, State = #state{peers = Peers0, stale_peers = Stale}) ->
    case maps:take(Node, Peers0) of
        {#peer{id = Id, exact = E, wildcards = W}, Peers} ->
            State1 = State#state{peers = Peers, stale_peers = queue:in({Id, E, W}, Stale)},
            write_peers(State1),
            State1;
        error ->
            State
    end.

%% Not a `set': each chunk of `delete_filters/3' would scan again the slots
%% that earlier chunks emptied.
new_peer_filters() ->
    ets:new(?MODULE, [ordered_set, protected]).

start_sync(Node, RequestRef, State = #state{peers = Peers}) ->
    #{Node := #peer{pid = Pid} = Peer} = Peers,
    Ref = make_ref(),
    self() ! {continue_sync, Pid, Ref, {start, RequestRef}},
    State#state{peers = Peers#{Node := Peer#peer{sync_ref = Ref}}}.

%% A peer that requests the full state again gets a new sync, which stops the
%% earlier one.
continue_sync(Pid, Ref, Continuation, State = #state{peers = Peers}) ->
    Node = node(Pid),
    case Peers of
        #{Node := #peer{pid = Pid, sync_ref = Ref}} ->
            {Result, T0, Sent} =
                case Continuation of
                    {start, RequestRef} ->
                        send(Pid, {sync_start, self(), RequestRef}),
                        {ets:select(?FILTERS, [{{'$1', '_'}, [], ['$1']}], ?SYNC_CHUNK_SIZE),
                         erlang:monotonic_time(millisecond), 0};
                    {Cont0, Started, N} ->
                        {ets:select(Cont0), Started, N}
                end,
            case Result of
                {Filters, Cont} ->
                    send(Pid, {sync, self(), Filters, true}),
                    self() ! {continue_sync, Pid, Ref, {Cont, T0, Sent + length(Filters)}},
                    ok;
                '$end_of_table' ->
                    send(Pid, {sync, self(), [], false}),
                    ?LOG_INFO("MQTT QoS 0 registry sent its ~b topic filters to node ~ts in ~b ms",
                              [Sent, Node, erlang:monotonic_time(millisecond) - T0])
            end,
            State;
        _ ->
            State
    end.

%% The full state replaces what the peer sent before, such as updates it sent
%% before it noticed that the connection went down. Every later change arrives
%% as an update, so a full state from a synced peer is ignored.
%%
%% A full state that an earlier entry for the peer requested is ignored too.
%% The peer can have sent it before the connection dropped again, and an entry
%% that is created afterwards gets no `DOWN' for that.
handle_sync_start(Pid, RequestRef, State0 = #state{peers = Peers, stale_peers = Stale}) ->
    Node = node(Pid),
    case Peers of
        #{Node := #peer{pid = Pid, sync = done}} ->
            State0;
        #{Node := #peer{pid = Pid, request_ref = RequestRef,
                        id = Id, exact = E, wildcards = W} = Peer0} ->
            Peer = Peer0#peer{id = erlang:unique_integer(),
                              exact = new_peer_filters(),
                              wildcards = new_peer_filters(),
                              sync = started,
                              sync_started_at = erlang:monotonic_time(millisecond),
                              sync_filters = 0},
            State = State0#state{peers = Peers#{Node := Peer},
                                 stale_peers = queue:in({Id, E, W}, Stale)},
            write_peers(State),
            State;
        _ ->
            State0
    end.

%% Chunks that arrive before `sync_start' belong to a sync that started before
%% the peer was discovered.
handle_sync(Pid, Filters, Continue, State = #state{peers = Peers}) ->
    Node = node(Pid),
    case Peers of
        #{Node := #peer{pid = Pid, sync = started} = Peer1} ->
            lists:foreach(fun(Filter) -> apply_op(add, Filter, Peer1) end, Filters),
            Received = Peer1#peer.sync_filters + length(Filters),
            case Continue of
                true ->
                    Peer = Peer1#peer{sync_filters = Received},
                    State#state{peers = Peers#{Node := Peer}};
                false ->
                    ?LOG_INFO("MQTT QoS 0 registry received the ~b topic filters of "
                              "node ~ts in ~b ms",
                              [Received, Node,
                               erlang:monotonic_time(millisecond) -
                               Peer1#peer.sync_started_at]),
                    Peer = Peer1#peer{sync = done, sync_filters = Received},
                    State1 = State#state{peers = Peers#{Node := Peer}},
                    write_peers(State1),
                    State1
            end;
        _ ->
            State
    end.

handle_update(Pid, Ops, State = #state{peers = Peers}) ->
    Node = node(Pid),
    case Peers of
        #{Node := #peer{pid = Pid} = Peer} ->
            lists:foreach(fun({Op, XSrc, BKey}) ->
                                  apply_op(Op, {XSrc, BKey}, Peer)
                          end, Ops);
        _ ->
            ok
    end,
    State.

apply_op(Op, {XSrc, BKey} = Filter, #peer{id = Id, exact = E, wildcards = W}) ->
    _ = case {is_exact(BKey), Op} of
            {true, add} ->
                ets:insert_new(E, {Filter}) andalso
                ets:insert(?REMOTE_EXACT, {Filter, Id});
            {true, remove} ->
                ets:take(E, Filter) =/= [] andalso
                ets:delete_object(?REMOTE_EXACT, {Filter, Id});
            {false, add} ->
                ets:insert_new(W, {Filter}) andalso
                rabbit_topic_trie:insert(?REMOTE_TRIE, ?REMOTE_TRIE_BINDINGS, XSrc, BKey, Id) andalso
                update_remote_wildcards(XSrc, 1);
            {false, remove} ->
                ets:take(W, Filter) =/= [] andalso
                delete_remote_wildcard(Id, Filter)
        end,
    ok.

delete_remote_wildcard(Id, {XSrc, BKey}) ->
    rabbit_topic_trie:delete(?REMOTE_TRIE, ?REMOTE_TRIE_BINDINGS, XSrc, BKey, Id) andalso
    update_remote_wildcards(XSrc, -1).

update_remote_wildcards(XSrc, Incr) ->
    case ets:update_counter(?REMOTE_WILDCARDS, XSrc, Incr, {XSrc, 0}) of
        0 -> ets:delete(?REMOTE_WILDCARDS, XSrc);
        _ -> true
    end.

%% Deletes up to `N' filters of peers that went down or synced again from the
%% remote tables.
cleanup_peers(0, State) ->
    State;
cleanup_peers(N, State = #state{stale_peers = Stale}) ->
    case queue:peek(Stale) of
        {value, {Id, E, W}} ->
            N1 = delete_filters(E, N, fun(F) -> ets:delete_object(?REMOTE_EXACT, {F, Id}) end),
            N2 = delete_filters(W, N1, fun(F) -> delete_remote_wildcard(Id, F) end),
            case ets:info(E, size) =:= 0 andalso ets:info(W, size) =:= 0 of
                true ->
                    ets:delete(E),
                    ets:delete(W),
                    cleanup_peers(max(N2 - 1, 0), State#state{stale_peers = queue:drop(Stale)});
                false ->
                    State
            end;
        empty ->
            State
    end.

%% Deletes up to `N' filters from `Tab', calls `Fun' for each, and returns how
%% many more could have been deleted.
delete_filters(_Tab, 0, _Fun) ->
    0;
delete_filters(Tab, N, Fun) ->
    case ets:select(Tab, [{{'$1'}, [], ['$1']}], N) of
        {Filters, _Continuation} ->
            lists:foreach(fun(Filter) ->
                                  _ = Fun(Filter),
                                  ets:delete(Tab, Filter)
                          end, Filters),
            N - length(Filters);
        '$end_of_table' ->
            N
    end.

write_peers(#state{peers = Peers}) ->
    Rows = [{Node, Id, PoolSize, Sync}
            || Node := #peer{id = Id,
                             relay_pool_size = PoolSize,
                             sync = Sync} <- Peers],
    ets:insert(?PEERS, {peers, Rows}).

%% A later op for the same filter replaces an earlier one instead of
%% cancelling it, because a peer can have the filter from a sync chunk.
pending(Op, Filter, State = #state{peers = Peers,
                                   pending = Pending0}) ->
    case map_size(Peers) of
        0 ->
            State;
        _ ->
            Pending = Pending0#{Filter => Op},
            case map_size(Pending) >= ?BATCH_SIZE of
                true -> flush(State#state{pending = Pending});
                false -> State#state{pending = Pending}
            end
    end.

flush(State = #state{pending = Pending})
  when map_size(Pending) =:= 0 ->
    State;
flush(State = #state{pending = Pending,
                     peers = Peers}) ->
    Ops = [{Op, XSrc, BKey} || {XSrc, BKey} := Op <- Pending],
    Msg = {update, self(), Ops},
    maps:foreach(fun(_Node, #peer{pid = Pid}) ->
                         send(Pid, Msg)
                 end, Peers),
    State#state{pending = #{}}.

send(Pid, Msg) ->
    _ = erlang:send(Pid, Msg, [noconnect]),
    ok.

%% Returning a timeout of 0 means that `timeout' is received once the mailbox
%% is empty. Pending updates are then sent, and the backlog is cleaned up.
reply(Reply, State0) ->
    State = maybe_tick(State0),
    case has_work(State) of
        true -> {reply, Reply, State, 0};
        false -> {reply, Reply, State}
    end.

noreply(State0) ->
    State = maybe_tick(State0),
    case has_work(State) of
        true -> {noreply, State, 0};
        false -> {noreply, State}
    end.

has_work(#state{pending = Pending,
                backlog = Backlog,
                stale_peers = Stale}) ->
    map_size(Pending) > 0 orelse not queue:is_empty(Backlog) orelse
    not queue:is_empty(Stale).

%% Every 100 messages, pending updates are sent and a few connections are
%% cleaned up, in case the mailbox does not become empty for a long time.
maybe_tick(State = #state{calls = 100}) ->
    %% Deleting a filter takes about as long as adding one, so `N' is much smaller
    %% than 100. Otherwise, waiting clients time out and reconnect, which leaves
    %% even more filters to delete.
    N = ?CLEANUP_CHUNK_SIZE div 100,
    cleanup_peers(N, cleanup(N, flush(State#state{calls = 0})));
maybe_tick(State = #state{calls = N}) ->
    State#state{calls = N + 1}.

info(#state{cluster_id = ClusterId,
            peers = Peers,
            pending = Pending,
            backlog = Backlog,
            stale_peers = Stale,
            relay_pool_size = PoolSize}) ->
    #{subscriptions => ets:info(?PID_FILTERS, size),
      filters => ets:info(?FILTERS, size),
      connections => ets:info(?PIDS, size),
      pending_updates => map_size(Pending),
      cleanup_backlog => queue:len(Backlog),
      peer_cleanup_backlog => queue:len(Stale),
      message_queue_len => element(2, process_info(self(), message_queue_len)),
      relay_pool_size => PoolSize,
      cluster_id => ClusterId,
      peers => #{Node => #{exact_filters => ets:info(E, size),
                           wildcard_filters => ets:info(W, size),
                           synced => Sync =:= done,
                           relay_pool_size => PS}
                 || Node := #peer{exact = E,
                                  wildcards = W,
                                  sync = Sync,
                                  relay_pool_size = PS} <- Peers}}.

%%%===================================================================
%%% Routing and delivery
%%%===================================================================

%% The IDs of stale peers are not in `?PEERS' and so are ignored.
route_peers(_XSrc, _RKeys, _Words, _RemoteWildcards, []) ->
    [];
route_peers(XSrc, RKeys, Words, RemoteWildcards, Peers) ->
    ExactIds = [Id || RKey <- RKeys,
                      Id <- ets:lookup_element(?REMOTE_EXACT, {XSrc, RKey}, 2, [])],
    Ids = case RemoteWildcards of
              true -> remote_wildcard_matches(XSrc, Words) ++ ExactIds;
              false -> ExactIds
          end,
    [{Node, PoolSize} || {Node, Id, PoolSize, _Sync} <- Peers,
                         lists:member(Id, Ids)].

remote_wildcard_matches(XSrc, WordsList) ->
    lists:append([rabbit_topic_trie:match(?REMOTE_TRIE, ?REMOTE_TRIE_BINDINGS, XSrc, Words, false)
                  || Words <- WordsList]).

any_match(_TrieTab, _BindTab, _XSrc, []) ->
    false;
any_match(TrieTab, BindTab, XSrc, [Words | Rest]) ->
    rabbit_topic_trie:has_match(TrieTab, BindTab, XSrc, Words) orelse
        any_match(TrieTab, BindTab, XSrc, Rest).

has_exact(XSrc, RKey) ->
    case ets:next(?EXACT, {XSrc, RKey, 0}) of
        {XSrc, RKey, _} -> true;
        _ -> false
    end.

local_wildcards(XSrc) ->
    ets:lookup_element(?WILDCARDS, XSrc, 2, 0) > 0.

exact_subscribers(XSrc, RKeys) ->
    [{?EXACT, XSrc, RKey} || RKey <- RKeys, has_exact(XSrc, RKey)].

wildcard_subscribers(XSrc, RKeys) ->
    case local_wildcards(XSrc) of
        true ->
            [{?TRIE_BINDINGS, NodeId, BKey}
             || RKey <- RKeys,
                {NodeId, BKey} <- rabbit_topic_trie:match_binding_keys(
                                    ?TRIE, ?TRIE_BINDINGS, XSrc,
                                    rabbit_db_topic_exchange:split_topic_key_binary(RKey))];
        false ->
            []
    end.

-spec deliver_to([subscribers()], mc:state(), #{rabbit_types:binding_key() => true}) -> ok.
deliver_to([], _, _) ->
    ok;
deliver_to([Subscribers], Msg, NoLocal) ->
    deliver_to_one(Subscribers, Msg, NoLocal);
deliver_to(Subscribers, Msg, NoLocal) ->
    deliver_to_many(Subscribers, Msg, NoLocal).

%% Every subscriber has exactly one matching subscription. Up to two
%% subscribers are found with `ets:next/2', which is cheaper than compiling a
%% match specification.
deliver_to_one({Tab, Prefix, BKey} = Subscribers, Msg, NoLocal) ->
    case ets:next(Tab, {Prefix, BKey, 0}) of
        {Prefix, BKey, Pid1} = Key1 ->
            Self = no_local_pid(BKey, NoLocal),
            Evt = event(mc:set_annotation(binding_keys, [BKey], Msg)),
            case ets:next(Tab, Key1) of
                {Prefix, BKey, Pid2} = Key2 ->
                    case ets:next(Tab, Key2) of
                        {Prefix, BKey, _} ->
                            send_chunks(select(Subscribers), Self, Evt);
                        _ ->
                            send_pids([Pid1, Pid2], Self, Evt)
                    end;
                _ ->
                    send_pids([Pid1], Self, Evt)
            end;
        _ ->
            ok
    end.

no_local_pid(BKey, NoLocal) ->
    case is_map_key(BKey, NoLocal) of
        true -> self();
        false -> none
    end.

send_chunks('$end_of_table', _, _) ->
    ok;
send_chunks({Pids, Cont}, Self, Evt) ->
    send_pids(Pids, Self, Evt),
    send_chunks(ets:select(Cont), Self, Evt).

send_pids([], _, _) ->
    ok;
send_pids([Self | Pids], Self, Evt) ->
    send_pids(Pids, Self, Evt);
send_pids([Pid | Pids], Self, Evt) ->
    gen_server:cast(Pid, Evt),
    send_pids(Pids, Self, Evt).

%% A connection that matches several binding keys receives the message once,
%% annotated with all of them. The subscribers of each binding key are read in
%% chunks, which are in pid order, and merged.
deliver_to_many(Subscribers, Msg, NoLocal) ->
    Streams = lists:append([stream(BKey, select(S)) || {_, _, BKey} = S <- Subscribers]),
    Self = case map_size(NoLocal) of
               0 -> none;
               _ -> self()
           end,
    merge(Streams, Self, Msg, NoLocal, #{}).

stream(BKey, {[], Cont}) ->
    stream(BKey, ets:select(Cont));
stream(BKey, {Pids, Cont}) ->
    [{BKey, Pids, Cont}];
stream(_, '$end_of_table') ->
    [].

merge([], _, _, _, _) ->
    ok;
merge([{BKey, Pids, Cont}], _, Msg, NoLocal, _) ->
    Evt = event(mc:set_annotation(binding_keys, [BKey], Msg)),
    send_chunks({Pids, Cont}, no_local_pid(BKey, NoLocal), Evt);
merge(Streams0, Self, Msg, NoLocal, Evts) ->
    Pid = lists:min([P || {_, [P | _], _} <- Streams0]),
    {BKeys0, Streams} = take(Pid, Streams0),
    BKeys = case Pid of
                Self -> [K || K <- BKeys0, not is_map_key(K, NoLocal)];
                _ -> BKeys0
            end,
    merge(Streams, Self, Msg, NoLocal, send_annotated(Pid, BKeys, Msg, Evts)).

take(Pid, Streams) ->
    lists:foldr(fun({BKey, [P | Pids], Cont}, {BKeys, Acc}) when P =:= Pid ->
                        {[BKey | BKeys], stream(BKey, {Pids, Cont}) ++ Acc};
                   (S, {BKeys, Acc}) ->
                        {BKeys, [S | Acc]}
                end, {[], []}, Streams).

send_annotated(_, [], _, Evts) ->
    Evts;
send_annotated(Pid, BKeys, Msg, Evts) ->
    case Evts of
        #{BKeys := Evt} ->
            gen_server:cast(Pid, Evt),
            Evts;
        _ ->
            Evt = event(mc:set_annotation(binding_keys, BKeys, Msg)),
            gen_server:cast(Pid, Evt),
            Evts#{BKeys => Evt}
    end.

select({Tab, Prefix, BKey}) ->
    ets:select(Tab, [{{{Prefix, BKey, '$1'}}, [], ['$1']}], ?SELECT_LIMIT).

event(Msg) ->
    {queue_event, ?QUEUE_TYPE_QOS_0,
     {?QUEUE_TYPE_QOS_0, _QPid = none, _QMsgId = none, _Redelivered = false, Msg}}.

send_to_peers([], _Evt) ->
    ok;
send_to_peers([{Node, PoolSize} | Peers], Evt) ->
    _ = erlang:send(relay_dest(Node, PoolSize), Evt, [noconnect]),
    send_to_peers(Peers, Evt).

%% The key is an atom and the destination of each node is kept, so that a
%% lookup doesn't build a tuple for every message and peer. A peer that
%% restarts can announce another pool size.
relay_dest(Node, PoolSize) ->
    case get(?MODULE) of
        #{Node := {PoolSize, Dest}} ->
            Dest;
        Dests0 ->
            Dests = case Dests0 of
                        undefined -> #{};
                        _ -> Dests0
                    end,
            Dest = {rabbit_mqtt_qos0_relay:name(erlang:phash2(self(), PoolSize) + 1), Node},
            put(?MODULE, Dests#{Node => {PoolSize, Dest}}),
            Dest
    end.

%%%===================================================================
%%% Helpers
%%%===================================================================

xsrc(#resource{virtual_host = VHost, kind = exchange, name = XNameBin}) ->
    {VHost, XNameBin}.

-spec is_exact(rabbit_types:binding_key()) -> boolean().
is_exact(BKey) ->
    Cp = case persistent_term:get(?CP_STAR_HASH, undefined) of
             undefined ->
                 P = binary:compile_pattern([<<"*">>, <<"#">>]),
                 persistent_term:put(?CP_STAR_HASH, P),
                 P;
             P ->
                 P
         end,
    case binary:match(BKey, Cp) of
        nomatch ->
            true;
        _ ->
            not lists:any(fun(W) -> W =:= <<"*">> orelse W =:= <<"#">> end,
                          rabbit_db_topic_exchange:split_topic_key_binary(BKey))
    end.
