%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2012, 2013 Steve Powell (Zteve.Powell@gmail.com)
%% -----------------------------------------------------------------------------

%% Tests for sjx_evaluator

%% -----------------------------------------------------------------------------
-module(sjx_evaluation_SUITE).

-compile(export_all).

-include_lib("eunit/include/eunit.hrl").

-import(sjx_evaluator, [evaluate/2]).

%% Fixed type info for identifiers
%%
-define(TEST_TYPE_INFO,
[ {<<"JMSType">>,          longstr, <<"string">>}
, {<<"JMSCorrelationID">>, longstr, <<"string">>}
, {<<"JMSMessageID">>,     longstr, <<"string">>}
, {<<"JMSDeliveryMode">>,  longstr, <<"string">>}
, {<<"JMSPriority">>,      longstr, <<"number">>}
, {<<"JMSTimestamp">>,     longstr, <<"number">>}
]).


all() ->
    [
      {group, non_parallel_tests}
    ].

groups() ->
    [
      {non_parallel_tests, [], [
                                basic_evaluate_test,
                                arithmetic_type_mismatch_test,
                                like_type_mismatch_test,
                                like_results_test,
                                like_long_multiline_subject_test,
                                arithmetic_overflow_test,
                                arithmetic_bignum_overflow_test,
                                between_error_propagation_test
                               ]}
    ].

%% -------------------------------------------------------------------
%% Test suite setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    Config.

end_per_suite(Config) ->
    Config.

init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(_Testcase, Config) ->
    Config.

end_per_testcase(_Testcase, Config) ->
    Config.

%% -------------------------------------------------------------------
%% Test cases.
%% -------------------------------------------------------------------

basic_evaluate_test(_Config) ->
    Hs = [{<<"JMSType">>, longstr, <<"car">>},
          {<<"colour">>, longstr, <<"blue">>},
          {<<"altcol">>, longstr, <<"'blue">>},
          {<<"likevar">>, longstr, <<"bl_ue">>},
          {<<"weight">>, signedint, 2501},
          {<<"WeIgHt">>, signedint, 2},
          {<<"afloat">>, float, 3.0e-2},
          {<<"abool">>, bool, false}],

    [ ?_assert(    eval(Hs, {'=', {'ident', <<"JMSType">>}, <<"car">>}                      ))
    , ?_assert(not eval(Hs, {'ident', <<"abool">>}                                          ))
    , ?_assert(    eval(Hs, {'not', {'ident', <<"abool">>}}                                 ))
    , ?_assert(    eval(Hs, {'=', {'ident', <<"colour">>}, <<"blue">>}                      ))
    , ?_assert(    eval(Hs, {'=', {'ident', <<"weight">>}, 2501}                            ))
    , ?_assert(    eval(Hs, {'=', {'ident', <<"WeIgHt">>}, 2}                               ))
    , ?_assert(    eval(Hs, {'=', 2501, {'ident', <<"weight">>}}                            ))
    , ?_assert(    eval(Hs, {'=', {'ident', <<"afloat">>}, 3.0e-2}                          ))
    , ?_assert(    eval(Hs, {'>', {'ident', <<"weight">>}, 2500}                            ))
    , ?_assert(    eval(Hs, {'<', {'ident', <<"weight">>}, 2502}                            ))
    , ?_assert(    eval(Hs, {'>=', {'ident', <<"weight">>}, 2501}                           ))
    , ?_assert(    eval(Hs, {'<=', {'ident', <<"weight">>}, 2501}                           ))
    , ?_assert(not eval(Hs, {'<=', {'ident', <<"weight">>}, 2500}                           ))
    , ?_assert(    eval(Hs, {'between', {'ident', <<"weight">>}, {'range', 0, 2501}}        ))
    , ?_assert(    eval(Hs, {'between', {'ident', <<"weight">>}, {'range', 2500, 2501}}     ))
    , ?_assert(    eval(Hs, {'between', 17, {'range', 17, 18}}                              ))
    , ?_assert(    eval(Hs, {'between', 17, {'range', 17, 17}}                              ))
    , ?_assert(    eval(Hs, {'not_between', 16, {'range', 17, 18}}                          ))
    , ?_assert(    eval(Hs, {'<', 2500, {'ident', <<"weight">>}}                            ))
    , ?_assert(    eval(Hs, {'>', 2502, {'ident', <<"weight">>}}                            ))
    , ?_assert(    eval(Hs, {'<=', 2500, {'ident', <<"weight">>}}                           ))
    , ?_assert(    eval(Hs, {'>=', 2502, {'ident', <<"weight">>}}                           ))
    , ?_assert(    eval(Hs, {'<=', 2501, {'ident', <<"weight">>}}                           ))
    , ?_assert(    eval(Hs, {'>=', 2501, {'ident', <<"weight">>}}                           ))
    , ?_assert(    eval(Hs, {'like', {'ident', <<"colour">>}, {<<"bl%">>, 'no_escape'}}     ))
    , ?_assert(    eval(Hs, {'like', {'ident', <<"likevar">>}, {<<"b_!_ue">>, <<"!">>}}     ))
    , ?_assert(    eval(Hs, {'like', {'ident', <<"colour">>}, {<<"bl_e">>, 'no_escape'}}    ))
    , ?_assert(    eval(Hs, {'not_like', {'ident', <<"colour">>}, {<<"l%">>, 'no_escape'}}  ))
    , ?_assert(not eval(Hs, {'not_like', {'ident', <<"colour">>}, {<<"bl%">>, 'no_escape'}} ))
    , ?_assert(    eval(Hs, {'in', {'ident', <<"colour">>}, [<<"blue">>, <<"green">>]}      ))
    , ?_assert(not eval(Hs, {'not_in', {'ident', <<"colour">>}, [<<"green">>, <<"blue">>]}  ))
    , ?_assert(not eval(Hs, {'in', {'ident', <<"colour">>}, [<<"bleen">>, <<"grue">>]}      ))
    , ?_assert(    eval(Hs, {'not_in', {'ident', <<"colour">>}, [<<"grue">>, <<"bleen">>]}  ))
    , ?_assert(    eval(Hs, {'not_like', {'ident', <<"altcol">>}, {<<"bl%">>, 'no_escape'}} ))
    , ?_assert(    eval(Hs, {'like', {'ident', <<"altcol">>}, {<<"'bl%">>, 'no_escape'}}    ))
    , ?_assert(    eval(Hs, {'or', {'and', {'like', {'ident', <<"colour">>}, {<<"bl%">>, 'no_escape'}}
                                         , {'>', {'ident', <<"weight">>}, 2500}}
                                 , false}                                                   ))
    , ?_assert(undefined =:= eval(Hs, {'<=', {'ident', <<"missing">>}, 2500}                ))
    , ?_assert(undefined =:= eval(Hs, {'in', {'ident', <<"missing">>}, [<<"blue">>]}        ))
    ].

eval(Hs, S) -> evaluate(S, Hs).

arithmetic_type_mismatch_test(_Config) ->
    ?assertEqual(error, evaluate({'+', <<"a">>, <<"b">>}, [])),
    ?assertEqual(error, evaluate({'-', <<"a">>, 1}, [])),
    ?assertEqual(error, evaluate({'*', 1, <<"a">>}, [])),
    ?assertEqual(error, evaluate({'/', 1, <<"a">>}, [])),
    ?assertEqual(error, evaluate({'-', <<"a">>}, [])),
    ?assertEqual(error, evaluate({'+', <<"a">>}, [])),
    ?assertEqual(error, evaluate({'-', true}, [])),

    Hs = [{<<"amount">>, longstr, <<"unknown">>}],
    ?assertEqual(error, eval(Hs, {'+', {'ident', <<"amount">>}, 1})),
    ?assertEqual(error, eval(Hs, {'>',     {'+', {'ident', <<"amount">>}, 1}, 100})),
    ?assertEqual(error, eval(Hs, {'>=',    {'+', {'ident', <<"amount">>}, 1}, 100})),
    ?assertEqual(error, eval(Hs, {'<>',    {'+', {'ident', <<"amount">>}, 1}, 100})),
    ?assertEqual(error, eval(Hs, {'not_in', {'+', {'ident', <<"amount">>}, 1}, [100]})).

like_type_mismatch_test(_Config) ->
    {ok, Regex} = rabbit_re:compile(<<"x">>),
    lists:foreach(
      fun({Pattern, Escape}) ->
          Like = {like, {ident, <<"p">>}, Pattern, Escape},
          NotLike = {not_like, {ident, <<"p">>}, Pattern, Escape},
          lists:foreach(
            fun({Type, Value}) ->
                Headers = [{<<"p">>, Type, Value}],
                ?assertEqual(error, evaluate(Like, Headers)),
                ?assertEqual(undefined, evaluate(NotLike, Headers))
            end,
            [{signedint, 1}, {double, 1.0}, {bool, true}]),
          ?assertEqual(undefined, evaluate(Like, [])),
          ?assertEqual(undefined, evaluate(NotLike, [])),
          ?assertEqual(true, evaluate(Like, [{<<"p">>, longstr, <<"x">>}])),
          ?assertEqual(false, evaluate(NotLike, [{<<"p">>, longstr, <<"x">>}])),
          ?assertEqual(false, evaluate(Like, [{<<"p">>, longstr, <<"y">>}])),
          ?assertEqual(true, evaluate(NotLike, [{<<"p">>, longstr, <<"y">>}]))
      end,
      [{<<"x">>, no_escape}, {regex, Regex}]).

like_results_test(_Config) ->
    Like = fun(Subject, Pattern, Escape) ->
                   evaluate({like, {ident, <<"p">>}, Pattern, Escape},
                            [{<<"p">>, longstr, Subject}])
           end,
    ?assertEqual(true,  Like(<<"blue">>, <<"bl%">>, no_escape)),
    ?assertEqual(true,  Like(<<"blue">>, <<"bl_e">>, no_escape)),
    ?assertEqual(true,  Like(<<"blue">>, <<"%">>, no_escape)),
    ?assertEqual(true,  Like(<<>>, <<"%">>, no_escape)),
    ?assertEqual(false, Like(<<"blue">>, <<"lu">>, no_escape)),
    ?assertEqual(false, Like(<<"blue">>, <<"bl_">>, no_escape)),
    ?assertEqual(false, Like(<<"blue">>, <<"red%">>, no_escape)),
    ?assertEqual(true,  Like(<<"bl_e">>, <<"bl!_e">>, <<"!">>)),
    ?assertEqual(false, Like(<<"blue">>, <<"bl!_e">>, <<"!">>)),
    ?assertEqual(true,  Like(<<"100%">>, <<"100!%">>, <<"!">>)),
    ?assertEqual(false, Like(<<"1000">>, <<"100!%">>, <<"!">>)),
    ?assertEqual(true,  Like(<<"a.b">>, <<"a.b">>, no_escape)),
    ?assertEqual(false, Like(<<"axb">>, <<"a.b">>, no_escape)),
    ?assertEqual(true,  Like(<<"ab">>, <<"%b">>, no_escape)),
    ?assertEqual(false, Like(<<"ba">>, <<"%b">>, no_escape)).

like_long_multiline_subject_test(_Config) ->
    Line = iolist_to_binary([lists:duplicate(299, $a), $\n]),
    Subject = iolist_to_binary([lists:duplicate(30_000, Line), <<"x">>]),
    {Micros, Result} =
        timer:tc(fun() ->
                         evaluate({like, {ident, <<"p">>}, <<"%a%b">>, no_escape},
                                  [{<<"p">>, longstr, Subject}])
                 end),
    ?assertEqual(false, Result),
    ?assert(Micros < 1_000_000).

%% Float arithmetic that would overflow to infinity raises `badarith`.
arithmetic_overflow_test(_Config) ->
    Hs = [{<<"p">>, double, 1.7e308}],
    ?assertEqual(error, eval(Hs, {'*', {'ident', <<"p">>}, 10.0})),
    ?assertEqual(error, eval(Hs, {'+', {'ident', <<"p">>}, {'ident', <<"p">>}})).

%% Repeated multiplication may reach Erlang's bignum limit and
%% raise `system_limit`.
arithmetic_bignum_overflow_test(_Config) ->
    Leaf = list_to_integer(lists:duplicate(100, $9)),
    ?assertEqual(error, eval([], nest_multiply(14, Leaf))).

nest_multiply(0, Leaf) -> Leaf;
nest_multiply(N, Leaf) ->
    Half = nest_multiply(N - 1, Leaf),
    {'*', Half, Half}.

between_error_propagation_test(_Config) ->
    ?assertEqual(error,     eval([], {'between',     {'unrecognised_op', 1, 2}, 5, 10})),
    ?assertEqual(undefined, eval([], {'not_between', {'unrecognised_op', 1, 2}, 5, 10})).
