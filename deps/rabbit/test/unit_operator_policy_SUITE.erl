%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_operator_policy_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").

-compile(export_all).

all() ->
    [
      {group, parallel_tests}
    ].

groups() ->
    [
      {parallel_tests, [parallel], [
          merge_operator_policy_definitions,
          operator_policy_wins_for_stream_max_segment_size_bytes,
          merge_max_age,
          max_age_validation,
          conflict_resolution_for_booleans
        ]}
    ].

init_per_testcase(_Testcase, Config) ->
    Config.

end_per_testcase(_TC, _Config) ->
    ok.


%% -------------------------------------------------------------------
%% Test Cases
%% -------------------------------------------------------------------

merge_operator_policy_definitions(_Config) ->
    P1 = undefined,
    P2 = [{definition, [{<<"message-ttl">>, 3000}]}],
    ?assertEqual([{<<"message-ttl">>, 3000}], rabbit_policy:merge_operator_definitions(P1, P2)),
    ?assertEqual([{<<"message-ttl">>, 3000}], rabbit_policy:merge_operator_definitions(P2, P1)),

    ?assertEqual([{<<"message-ttl">>, 3000}], rabbit_policy:merge_operator_definitions(P1, rabbit_data_coercion:to_map(P2))),
    ?assertEqual([{<<"message-ttl">>, 3000}], rabbit_policy:merge_operator_definitions(rabbit_data_coercion:to_map(P2), P1)),

    ?assertEqual(undefined, rabbit_policy:merge_operator_definitions(undefined, undefined)),

    ?assertEqual([], rabbit_policy:merge_operator_definitions([],  [])),
    ?assertEqual([], rabbit_policy:merge_operator_definitions(#{}, [])),
    ?assertEqual([], rabbit_policy:merge_operator_definitions(#{}, #{})),
    ?assertEqual([], rabbit_policy:merge_operator_definitions([],  #{})),

    %% operator policy takes precedence
    ?assertEqual([{<<"message-ttl">>, 3000}], rabbit_policy:merge_operator_definitions(
      [{definition, [
        {<<"message-ttl">>, 5000}
      ]}],
      [{definition, [
        {<<"message-ttl">>, 3000}
      ]}]
    )),

    ?assertEqual([{<<"delivery-limit">>, 20},
                  {<<"message-ttl">>, 3000}],
                  rabbit_policy:merge_operator_definitions(
                    [{definition, [
                      {<<"message-ttl">>, 5000},
                      {<<"delivery-limit">>, 20}
                    ]}],
                    [{definition, [
                      {<<"message-ttl">>, 3000}
                    ]}])
    ),

    ?assertEqual(
                 [{<<"delivery-limit">>, 20},
                  {<<"message-ttl">>,    3000},
                  {<<"unknown">>,        <<"value">>}],

                  rabbit_policy:merge_operator_definitions(
                    #{definition => #{
                      <<"message-ttl">> => 5000,
                      <<"delivery-limit">> => 20
                    }},
                    #{definition => #{
                      <<"message-ttl">> => 3000,
                      <<"unknown">> => <<"value">>
                    }})
    ),

    ?assertEqual(
                 [{<<"delivery-limit">>, 20},
                  {<<"message-ttl">>, 3000}],

                  rabbit_policy:merge_operator_definitions(
                    #{definition => #{
                      <<"message-ttl">> => 5000,
                      <<"delivery-limit">> => 20
                    }},
                    [{definition, [
                      {<<"message-ttl">>, 3000}
                    ]}])
    ).

operator_policy_wins_for_stream_max_segment_size_bytes(_Config) ->
    ?assertEqual([{<<"stream-max-segment-size-bytes">>, 50_000_000}],
                 rabbit_policy:merge_operator_definitions(
                   [{definition, [{<<"stream-max-segment-size-bytes">>, 10_000_000}]}],
                   [{definition, [{<<"stream-max-segment-size-bytes">>, 50_000_000}]}])).

merge_max_age(_Config) ->
    Merge = fun(Val, OpVal) ->
                    rabbit_policy:merge_operator_definitions(
                      [{definition, [{<<"max-age">>, Val}]}],
                      [{definition, [{<<"max-age">>, OpVal}]}])
            end,
    ?assertEqual([{<<"max-age">>, <<"12h">>}], Merge(<<"12h">>, <<"7D">>)),
    ?assertEqual([{<<"max-age">>, <<"12h">>}], Merge(<<"1Y">>, <<"12h">>)),
    ?assertEqual([{<<"max-age">>, <<"90m">>}], Merge(<<"90m">>, <<"2h">>)).

max_age_validation(_Config) ->
    ?assertEqual(ok, rabbit_policies:validate_policy([{<<"max-age">>, <<"7D">>}])),
    [?assertMatch({error, _, _}, rabbit_policies:validate_policy([{<<"max-age">>, V}]))
     || V <- [7, <<"7">>, true, [<<"7D">>]]].

  conflict_resolution_for_booleans(_Config) ->
    ?assertEqual(
      [
        {<<"remote-dc-replicate">>, true}
      ],
      rabbit_policy:merge_operator_definitions(
         #{definition => #{
           <<"remote-dc-replicate">> => true
         }},
         [{definition, [
           {<<"remote-dc-replicate">>, true}
         ]}])),

    ?assertEqual(
      [
        {<<"remote-dc-replicate">>, false}
      ],
      rabbit_policy:merge_operator_definitions(
        #{definition => #{
          <<"remote-dc-replicate">> => false
        }},
        [{definition, [
          {<<"remote-dc-replicate">>, false}
        ]}])),

    ?assertEqual(
      [
        {<<"remote-dc-replicate">>, true}
      ],
      rabbit_policy:merge_operator_definitions(
        #{definition => #{
          <<"remote-dc-replicate">> => false
        }},
        [{definition, [
          {<<"remote-dc-replicate">>, true}
        ]}])),

    ?assertEqual(
      [
        {<<"remote-dc-replicate">>, false}
      ],
      rabbit_policy:merge_operator_definitions(
        #{definition => #{
          <<"remote-dc-replicate">> => true
        }},
        [{definition, [
          {<<"remote-dc-replicate">>, false}
        ]}])).