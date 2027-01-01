%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% A topic trie stored in two ETS tables owned by the caller.
%%
%% 1. Trie edges table (set): {Key, ChildNodeId, ChildCount}
%%    Key = {ParentNodeId, Word}
%%    Navigation: ets:lookup_element/4 for O(1) edge traversal.
%%
%% 2. Leaf bindings table (ordered_set): {{NodeId, BindingKey, Dest}}
%%    Collection: ets:next/2 probes for fanout 0-2 (fast path), then
%%    ets:select/2 with a partially bound key for fanout > 2 (does an
%%    O(log N) seek followed by O(F) range scan).
%%
%% XSrc       = {VHost, ExchangeName} (binaries)
%% NodeId     = {root, XSrc} | reference() | integer()
%% Word       = binary() (a single topic segment, e.g. <<"foo">>, <<"*">>, <<"#">>)
%% ChildCount = non_neg_integer() (number of outgoing edges)
%% Dest       = term()
%%
%% The root node ID contains the exchange and all other node IDs are unique, so
%% exchanges can share the tables without the exchange being part of each key.
%%
%% Routing walks the trie (branching on literal word, <<"*">>, <<"#">>)
%% then collects destinations from the bindings table at each matching
%% leaf. This is O(depth * 3) for the trie walk, plus O(log N) per
%% leaf for fanout 0-2, or O(log N + F) per leaf for fanout F > 2.
%%
%% The Khepri topic binding projection uses the same layout, but keeps its
%% own copy of the insert and delete functions in `rabbit_khepri' because
%% Khepri stores the projection function together with the functions it calls.
%% That copy creates references as node IDs, `insert/5' small integers, which
%% take less memory.

-module(rabbit_topic_trie).

-include_lib("rabbit_common/include/rabbit.hrl").

-export([insert/5,
         delete/5,
         match/5,
         match_v5/6,
         has_match/4,
         match_binding_keys/4]).

-type xsrc() :: {rabbit_types:vhost(), rabbit_misc:resource_name()}.
-type node_id() :: {root, xsrc()} | root | reference() | integer().
-type words() :: [binary()].
-type match_result() :: [Dest :: term() |
                         {Dest :: term(), rabbit_types:binding_key()}].

-export_type([xsrc/0,
              node_id/0]).

%% Returns false if the binding already existed.
-spec insert(ets:tab(), ets:tab(), xsrc(), rabbit_types:binding_key(), term()) ->
    boolean().
insert(TrieTab, BindTab, XSrc, BindingKey, Dest) ->
    Words = rabbit_db_topic_exchange:split_topic_key_binary(BindingKey),
    Leaf = follow_down_create(TrieTab, {root, XSrc}, none, Words),
    ets:insert_new(BindTab, {{Leaf, BindingKey, Dest}}).

%% Returns false if the binding did not exist.
-spec delete(ets:tab(), ets:tab(), xsrc(), rabbit_types:binding_key(), term()) ->
    boolean().
delete(TrieTab, BindTab, XSrc, BindingKey, Dest) ->
    Words = rabbit_db_topic_exchange:split_topic_key_binary(BindingKey),
    case follow_down_get_path(TrieTab, {root, XSrc}, none, Words, []) of
        {ok, Leaf, Path} ->
            case ets:take(BindTab, {Leaf, BindingKey, Dest}) of
                [_] ->
                    gc_path(TrieTab, BindTab, Path),
                    true;
                [] ->
                    false
            end;
        error ->
            false
    end.

%% Returns destinations with their binding keys if `ReturnBindingKeys' is
%% true, except for exchanges. A destination appears once for each of its
%% matching binding keys.
-spec match(ets:tab(), ets:tab(), xsrc(), words(), boolean()) ->
    match_result().
match(TrieTab, BindTab, XSrc, Words, ReturnBindingKeys) ->
    {_Seen, Acc} = trie_match(none, TrieTab, BindTab, {root, XSrc}, Words,
                              ReturnBindingKeys, 0, {no_memo, []}),
    Acc.

%% Same as `match/5' for the tables of the Khepri topic binding projections v4
%% and v5, where the edge keys are {XSrc, ParentNodeId, Word}.
-spec match_v5(ets:tab(), ets:tab(), xsrc(), node_id(), words(), boolean()) ->
    match_result().
match_v5(TrieTab, BindTab, XSrc, Root, Words, ReturnBindingKeys) ->
    {_Seen, Acc} = trie_match(XSrc, TrieTab, BindTab, Root, Words,
                              ReturnBindingKeys, 0, {no_memo, []}),
    Acc.

%% Returns whether `match/5' would return a non-empty list, without
%% collecting the destinations.
-spec has_match(ets:tab(), ets:tab(), xsrc(), words()) -> boolean().
has_match(TrieTab, BindTab, XSrc, Words) ->
    try trie_match(none, TrieTab, BindTab, {root, XSrc}, Words,
                   has_match, 0, {no_memo, []}) of
        _ -> false
    catch throw:{?MODULE, has_match} -> true
    end.

%% Returns each matching binding key once, with the trie node that holds its
%% bindings, without collecting the destinations.
-spec match_binding_keys(ets:tab(), ets:tab(), xsrc(), words()) ->
    [{node_id(), rabbit_types:binding_key()}].
match_binding_keys(TrieTab, BindTab, XSrc, Words) ->
    {_Seen, Acc} = trie_match(none, TrieTab, BindTab, {root, XSrc}, Words,
                              binding_keys, 0, {no_memo, []}),
    Acc.

%% With two or more '#' edges on the path, the walk can reach the same
%% {node, remaining words} state many times, and the number of such repeats
%% grows combinatorially with the routing key length. Seen states are
%% therefore recorded and skipped. Hashes counts the '#' edges taken so far;
%% with fewer than two, states cannot repeat and no bookkeeping is done.
trie_match(XSrc, TrieTab, BindTab, Node, Words, BKeys, Hashes, State)
  when Hashes < 2 ->
    trie_match1(XSrc, TrieTab, BindTab, Node, Words, BKeys, Hashes, State);
trie_match(XSrc, TrieTab, BindTab, Node, Words, BKeys, Hashes, {no_memo, Acc}) ->
    trie_match(XSrc, TrieTab, BindTab, Node, Words, BKeys, Hashes, {#{}, Acc});
trie_match(XSrc, TrieTab, BindTab, Node, Words, BKeys, Hashes, {Seen, Acc} = State) ->
    case Seen of
        #{{Node, Words} := _} ->
            State;
        _ ->
            trie_match1(XSrc, TrieTab, BindTab, Node, Words, BKeys, Hashes,
                        {Seen#{{Node, Words} => []}, Acc})
    end.

trie_match1(XSrc, TrieTab, BindTab, Node, [], BKeys, Hashes, {Seen, Acc0}) ->
    Acc1 = trie_bindings(BindTab, Node, BKeys, Acc0),
    trie_match_try(XSrc, TrieTab, BindTab, Node, <<"#">>,
                   fun trie_match_skip_any/8,
                   [], BKeys, Hashes + 1, {Seen, Acc1});
trie_match1(XSrc, TrieTab, BindTab, Node, [W | RestW] = Words, BKeys, Hashes, State0) ->
    %% In binding keys, `*' and `#' are always wildcards. Following such a
    %% routing key word as a literal would visit the nodes below twice.
    State1 = case W of
                 <<"*">> -> State0;
                 <<"#">> -> State0;
                 _ -> trie_match_try(XSrc, TrieTab, BindTab, Node, W,
                                     fun trie_match/8,
                                     RestW, BKeys, Hashes, State0)
             end,
    State2 = trie_match_try(XSrc, TrieTab, BindTab, Node, <<"*">>,
                            fun trie_match/8,
                            RestW, BKeys, Hashes, State1),
    trie_match_try(XSrc, TrieTab, BindTab, Node, <<"#">>,
                   fun trie_match_skip_any/8,
                   Words, BKeys, Hashes + 1, State2).

trie_match_try(XSrc, TrieTab, BindTab, Node, Word, MatchFun, RestW, BKeys, Hashes,
               State) ->
    case ets:lookup_element(TrieTab, edge_key(XSrc, Node, Word), 2, undefined) of
        undefined ->
            State;
        NextNode ->
            MatchFun(XSrc, TrieTab, BindTab, NextNode, RestW, BKeys, Hashes, State)
    end.

edge_key(none, Node, Word) -> {Node, Word};
edge_key(XSrc, Node, Word) -> {XSrc, Node, Word}.

trie_match_skip_any(XSrc, TrieTab, BindTab, Node, [], BKeys, Hashes, State) ->
    trie_match(XSrc, TrieTab, BindTab, Node, [], BKeys, Hashes, State);
trie_match_skip_any(XSrc, TrieTab, BindTab, Node, [_ | RestW] = Words, BKeys,
                    Hashes, State) ->
    trie_match_skip_any(
      XSrc, TrieTab, BindTab, Node, RestW, BKeys, Hashes,
      trie_match(XSrc, TrieTab, BindTab, Node, Words, BKeys, Hashes, State)).

%% Collect all destinations bound at the given trie node.
%%
%% Uses ets:next/2 for up to two elements (fast path for the common
%% fanout 0-2 cases), then switches to ets:select/2 when fanout > 2.
%%
%% ets:select/2 occurs the expensive match spec compilation overhead.
%% For larger fanouts, the cost for compiling the match spec amortises.
%% ets:select/2 occurs an O(log N) seek followed by an O(F) range scan,
%% which is cheaper than F individual ets:next/2 calls
%% (each O(log N) due to CATree fresh-stack allocation).
trie_bindings(BindingTab, NodeId, has_match, Acc) ->
    case has_bindings(BindingTab, NodeId) of
        true -> throw({?MODULE, has_match});
        false -> Acc
    end;
trie_bindings(BindingTab, NodeId, binding_keys, Acc) ->
    case ets:next(BindingTab, first_key(NodeId)) of
        {NodeId, BKey, _} -> [{NodeId, BKey} | Acc];
        _ -> Acc
    end;
trie_bindings(BindingTab, NodeId, BKeys, Acc) ->
    case ets:next(BindingTab, first_key(NodeId)) of
        {NodeId, BKey1, Dest1} = Key1 ->
            case ets:next(BindingTab, Key1) of
                {NodeId, BKey2, Dest2} = Key2 ->
                    case ets:next(BindingTab, Key2) of
                        {NodeId, _, _} ->
                            collect_select(BindingTab, NodeId, BKeys, Acc);
                        _ ->
                            Acc1 = collect_binding(Dest1, BKey1, BKeys, Acc),
                            collect_binding(Dest2, BKey2, BKeys, Acc1)
                    end;
                _ ->
                    collect_binding(Dest1, BKey1, BKeys, Acc)
            end;
        _ ->
            Acc
    end.

collect_binding(#resource{kind = exchange} = Dest, _BindingKey, _ReturnBindingKeys, Acc) ->
    [Dest | Acc];
collect_binding(Dest, BindingKey, true, Acc) ->
    [{Dest, BindingKey} | Acc];
collect_binding(Dest, _BindingKey, false, Acc) ->
    [Dest | Acc].

collect_select(BindingTab, NodeId, false, Acc) ->
    Dests = ets:select(BindingTab,
                       [{{{NodeId, '_', '$1'}}, [], ['$1']}]),
    Dests ++ Acc;
collect_select(BindingTab, NodeId, true, Acc) ->
    DestsAndBKeys = ets:select(BindingTab,
                               [{{{NodeId, '$1', '$2'}}, [], [{{'$2', '$1'}}]}]),
    format_dest_bkeys(DestsAndBKeys, Acc).

format_dest_bkeys([], Acc) ->
    Acc;
format_dest_bkeys([{#resource{kind = exchange} = Dest, _BKey} | Rest], Acc) ->
    format_dest_bkeys(Rest, [Dest | Acc]);
format_dest_bkeys([DestBKey | Rest], Acc) ->
    format_dest_bkeys(Rest, [DestBKey | Acc]).

follow_down_create(_TrieTab, NodeId, _ParentKey, []) ->
    NodeId;
follow_down_create(TrieTab, ParentId, ParentKey, [Word | Rest]) ->
    Key = {ParentId, Word},
    case ets:lookup_element(TrieTab, Key, 2, undefined) of
        undefined ->
            NewId = erlang:unique_integer(),
            ets:insert(TrieTab, {Key, NewId, 0}),
            _ = case ParentKey of
                    none ->
                        ok;
                    _ ->
                        ets:update_counter(TrieTab, ParentKey, {3, 1})
                end,
            follow_down_create(TrieTab, NewId, Key, Rest);
        ChildId ->
            follow_down_create(TrieTab, ChildId, Key, Rest)
    end.

follow_down_get_path(_TrieTab, NodeId, _ParentKey, [], Path) ->
    {ok, NodeId, Path};
follow_down_get_path(TrieTab, ParentId, ParentKey, [Word | Rest], Path) ->
    Key = {ParentId, Word},
    case ets:lookup_element(TrieTab, Key, 2, undefined) of
        undefined ->
            error;
        ChildId ->
            follow_down_get_path(TrieTab, ChildId, Key, Rest,
                                 [{Key, ParentKey, ChildId} | Path])
    end.

%% Walk the path bottom-up (path is already in leaf-to-root order).
%% At each level, if the child node has no outgoing edges and no bindings,
%% delete the edge, decrement the parent's count, and continue upward.
gc_path(_TrieTab, _BindTab, []) ->
    ok;
gc_path(TrieTab, BindTab, [{Key, ParentEdgeKey, ChildId} | Rest]) ->
    case ets:lookup_element(TrieTab, Key, 3, 0) =:= 0 andalso
         not has_bindings(BindTab, ChildId) of
        true ->
            ets:delete(TrieTab, Key),
            _ = case ParentEdgeKey of
                    none ->
                        ok;
                    _ ->
                        ets:update_counter(TrieTab, ParentEdgeKey, {3, -1})
                end,
            gc_path(TrieTab, BindTab, Rest);
        false ->
            ok
    end.

has_bindings(BindTab, NodeId) ->
    case ets:next(BindTab, first_key(NodeId)) of
        {NodeId, _, _} -> true;
        _ -> false
    end.

%% A number sorts before any binding key, whatever the type of `Dest'.
first_key(NodeId) ->
    {NodeId, 0, 0}.
