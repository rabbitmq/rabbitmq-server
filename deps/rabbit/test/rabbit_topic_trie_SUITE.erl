%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_topic_trie_SUITE).

-include_lib("proper/include/proper.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-compile([export_all, nowarn_export_all]).

-define(XSRC, {<<"/">>, <<"amq.topic">>}).

all() ->
    [insert_delete,
     destination_types,
     empty_binding_key,
     exchange_destinations,
     separate_exchanges,
     separate_exchanges_delete,
     large_fanout,
     prop_match,
     prop_lifecycle].

init_per_testcase(_Testcase, Config) ->
    Trie = ets:new(trie, [set, public]),
    Bindings = ets:new(bindings, [ordered_set, public]),
    [{tables, {Trie, Bindings}} | Config].

end_per_testcase(_Testcase, Config) ->
    {Trie, Bindings} = ?config(tables, Config),
    ets:delete(Trie),
    ets:delete(Bindings),
    Config.

insert_delete(Config) ->
    {T, B} = ?config(tables, Config),
    ?assert(rabbit_topic_trie:insert(T, B, ?XSRC, <<"a.*.c">>, d1)),
    ?assertNot(rabbit_topic_trie:insert(T, B, ?XSRC, <<"a.*.c">>, d1)),
    ?assert(rabbit_topic_trie:insert(T, B, ?XSRC, <<"a.#">>, d2)),
    ?assertEqual([d1, d2], match(T, B, <<"a.b.c">>, false)),
    ?assertEqual([{d1, <<"a.*.c">>}, {d2, <<"a.#">>}], match(T, B, <<"a.b.c">>, true)),
    ?assertNot(rabbit_topic_trie:delete(T, B, ?XSRC, <<"a.*.c">>, d2)),
    ?assertNot(rabbit_topic_trie:delete(T, B, ?XSRC, <<"x.y">>, d1)),
    ?assert(rabbit_topic_trie:delete(T, B, ?XSRC, <<"a.*.c">>, d1)),
    ?assertEqual([d2], match(T, B, <<"a.b.c">>, false)),
    ?assert(rabbit_topic_trie:delete(T, B, ?XSRC, <<"a.#">>, d2)),
    ?assertEqual(0, ets:info(T, size)),
    ?assertEqual(0, ets:info(B, size)).

destination_types(Config) ->
    {T, B} = ?config(tables, Config),
    QName = rabbit_misc:r(<<"/">>, queue, <<"q">>),
    Dests = [self(), node(), QName, make_ref()],
    [true = rabbit_topic_trie:insert(T, B, ?XSRC, <<"a.*">>, D) || D <- Dests],
    ?assertEqual(lists:sort([{D, <<"a.*">>} || D <- Dests]),
                 match(T, B, <<"a.b">>, true)).

%% An empty binding key binds at the root node.
empty_binding_key(Config) ->
    {T, B} = ?config(tables, Config),
    true = rabbit_topic_trie:insert(T, B, ?XSRC, <<>>, self()),
    true = rabbit_topic_trie:insert(T, B, ?XSRC, <<>>, node()),
    ?assertEqual(lists:sort([{self(), <<>>}, {node(), <<>>}]), match(T, B, <<>>, true)),
    ?assertEqual([], match(T, B, <<"a">>, true)),
    ?assert(rabbit_topic_trie:has_match(T, B, ?XSRC, [])),
    ?assertNot(rabbit_topic_trie:has_match(T, B, ?XSRC, [<<"a">>])),
    ?assertEqual([{{root, ?XSRC}, <<>>}], rabbit_topic_trie:match_binding_keys(T, B, ?XSRC, [])),
    true = rabbit_topic_trie:delete(T, B, ?XSRC, <<>>, self()),
    ?assertEqual([node()], match(T, B, <<>>, false)).

exchange_destinations(Config) ->
    {T, B} = ?config(tables, Config),
    XName = rabbit_misc:r(<<"/">>, exchange, <<"x">>),
    QName = rabbit_misc:r(<<"/">>, queue, <<"q">>),
    true = rabbit_topic_trie:insert(T, B, ?XSRC, <<"a">>, XName),
    true = rabbit_topic_trie:insert(T, B, ?XSRC, <<"a">>, QName),
    ?assertEqual(lists:sort([XName, {QName, <<"a">>}]), match(T, B, <<"a">>, true)).

separate_exchanges(Config) ->
    {T, B} = ?config(tables, Config),
    XSrc2 = {<<"/">>, <<"other">>},
    true = rabbit_topic_trie:insert(T, B, ?XSRC, <<"a.*">>, d1),
    true = rabbit_topic_trie:insert(T, B, XSrc2, <<"a.*">>, d2),
    ?assertEqual([d1], match(T, B, <<"a.b">>, false)),
    ?assertEqual([d2], rabbit_topic_trie:match(T, B, XSrc2, [<<"a">>, <<"b">>], false)).

separate_exchanges_delete(Config) ->
    {T, B} = ?config(tables, Config),
    XSrc2 = {<<"/">>, <<"other">>},
    BKeys = [<<>>, <<"a">>, <<"a.*">>, <<"a.#">>],
    [true = rabbit_topic_trie:insert(T, B, X, BKey, d) || X <- [?XSRC, XSrc2], BKey <- BKeys],
    [true = rabbit_topic_trie:delete(T, B, ?XSRC, BKey, d) || BKey <- BKeys],
    [?assertNot(rabbit_topic_trie:has_match(T, B, ?XSRC, Words))
     || Words <- [[], [<<"a">>], [<<"a">>, <<"b">>]]],
    ?assertEqual([{d, <<>>}], rabbit_topic_trie:match(T, B, XSrc2, [], true)),
    ?assertEqual([{d, <<"a.#">>}, {d, <<"a.*">>}],
                 lists:sort(rabbit_topic_trie:match(T, B, XSrc2, [<<"a">>, <<"b">>], true))),
    [true = rabbit_topic_trie:delete(T, B, XSrc2, BKey, d) || BKey <- BKeys],
    ?assertEqual(0, ets:info(T, size)),
    ?assertEqual(0, ets:info(B, size)).

large_fanout(Config) ->
    {T, B} = ?config(tables, Config),
    N = 10_000,
    Dests = lists:seq(1, N),
    [true = rabbit_topic_trie:insert(T, B, ?XSRC, <<"a.+.#">>, D) || D <- Dests],
    true = rabbit_topic_trie:insert(T, B, ?XSRC, <<"a.*">>, d),
    ?assertEqual(N, length(match(T, B, <<"a.+">>, true)) - 1),
    [true = rabbit_topic_trie:delete(T, B, ?XSRC, <<"a.+.#">>, D) || D <- Dests],
    ?assertEqual([d], match(T, B, <<"a.+">>, false)).

%% Each matching binding is returned exactly once, also for routing keys
%% that contain the words `*' and `#'. `has_match/4' and
%% `match_binding_keys/4' agree with `match/5'.
prop_match(Config) ->
    {T, B} = ?config(tables, Config),
    run_proper(
      fun() ->
              ?FORALL(
                 {Filters, Topics},
                 {resize(10, list(rabbit_db_topic_exchange_SUITE:topic_filter_gen())),
                  resize(10, list(routing_key_gen()))},
                 begin
                     Bindings = lists:usort([{F, Dest} || {Dest, F} <- lists:enumerate(Filters)]),
                     [true = rabbit_topic_trie:insert(T, B, ?XSRC, F, D) || {F, D} <- Bindings],
                     Result = lists:all(
                                fun(Topic) ->
                                        Expected = lists:usort(
                                                     [{D, F} || {F, D} <- Bindings,
                                                                rabbit_db_topic_exchange_SUITE:ref_match_filter(F, Topic)]),
                                        Words = rabbit_db_topic_exchange:split_topic_key_binary(Topic),
                                        Expected =:= lists:sort(
                                                       rabbit_topic_trie:match(T, B, ?XSRC, Words, true)) andalso
                                        (Expected =/= []) =:= rabbit_topic_trie:has_match(T, B, ?XSRC, Words) andalso
                                        Expected =:= lists:sort(
                                                       [{D, F} || {NodeId, F} <- rabbit_topic_trie:match_binding_keys(T, B, ?XSRC, Words),
                                                                  D <- ets:select(B, [{{{NodeId, F, '$1'}}, [], ['$1']}])])
                                end, Topics),
                     [true = rabbit_topic_trie:delete(T, B, ?XSRC, F, D) || {F, D} <- Bindings],
                     Result andalso ets:info(T, size) =:= 0 andalso ets:info(B, size) =:= 0
                 end)
      end).

%% Deleting bindings in any order removes every trie node.
prop_lifecycle(Config) ->
    {T, B} = ?config(tables, Config),
    run_proper(
      fun() ->
              ?FORALL(
                 Pairs,
                 resize(15, non_empty(list({rabbit_db_topic_exchange_SUITE:topic_filter_gen(),
                                            oneof([d1, d2, d3])}))),
                 begin
                     Unique = lists:usort(Pairs),
                     Inserted = [rabbit_topic_trie:insert(T, B, ?XSRC, F, D) || {F, D} <- Pairs],
                     InsertOk = length([I || I <- Inserted, I]) =:= length(Unique),
                     SizeOk = ets:info(B, size) =:= length(Unique),
                     Deleted = [rabbit_topic_trie:delete(T, B, ?XSRC, F, D) || {F, D} <- shuffle(Unique)],
                     InsertOk andalso SizeOk andalso lists:all(fun(D) -> D end, Deleted) andalso
                     ets:info(T, size) =:= 0 andalso ets:info(B, size) =:= 0
                 end)
      end).

routing_key_gen() ->
    ?LET(Words, resize(5, list(oneof([rabbit_db_topic_exchange_SUITE:topic_word_gen(),
                                      <<"*">>, <<"#">>]))),
         list_to_binary(lists:join(".", Words))).

match(T, B, RoutingKey, ReturnBindingKeys) ->
    Words = rabbit_db_topic_exchange:split_topic_key_binary(RoutingKey),
    lists:usort(rabbit_topic_trie:match(T, B, ?XSRC, Words, ReturnBindingKeys)).

run_proper(Fun) ->
    ?assert(proper:counterexample(Fun(), [{numtests, 200},
                                          {on_output, fun(".", _) -> ok;
                                                         (F, A) -> ct:pal(F, A)
                                                      end}])).

shuffle(L) ->
    [X || {_, X} <- lists:sort([{rand:uniform(), X} || X <- L])].
