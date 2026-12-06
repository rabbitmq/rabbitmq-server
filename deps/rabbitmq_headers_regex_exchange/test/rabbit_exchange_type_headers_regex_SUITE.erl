%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_exchange_type_headers_regex_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(X, <<"headers-regex">>).
-define(QS, [<<"q1">>, <<"q2">>, <<"q3">>]).

all() ->
    [
     {group, tests}
    ].

groups() ->
    [
     {tests, [], [
                  match_all,
                  match_all_is_the_default,
                  match_any,
                  match_all_with_x,
                  match_any_with_x,
                  x_arguments_are_skipped_without_x,
                  header_presence,
                  non_string_values,
                  non_string_headers,
                  excessive_backtracking,
                  invalid_x_match,
                  invalid_pattern,
                  pattern_too_large
                 ]}
    ].

suite() ->
    [{timetrap, {minutes, 3}}].

%% -------------------------------------------------------------------
%% Test suite setup/teardown
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config, [{rmq_nodename_suffix, Group}]),
    rabbit_ct_helpers:run_steps(Config1,
                                rabbit_ct_broker_helpers:setup_steps() ++
                                rabbit_ct_client_helpers:setup_steps()).

end_per_group(_, Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
                                         rabbit_ct_client_helpers:teardown_steps() ++
                                             rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, 0),
    #'exchange.declare_ok'{} = amqp_channel:call(Ch, #'exchange.declare'{exchange = ?X,
                                                                         type = <<"x-headers-regex">>,
                                                                         durable = true}),
    [#'queue.declare_ok'{} = amqp_channel:call(Ch, #'queue.declare'{queue = Q, durable = true})
     || Q <- ?QS],
    rabbit_ct_client_helpers:close_channel(Ch),
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, 0),
    [#'queue.delete_ok'{} = amqp_channel:call(Ch, #'queue.delete'{queue = Q}) || Q <- ?QS],
    #'exchange.delete_ok'{} = amqp_channel:call(Ch, #'exchange.delete'{exchange = ?X}),
    rabbit_ct_client_helpers:close_channel(Ch),
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Test cases
%% -------------------------------------------------------------------

match_all(Config) ->
    bind(Config, <<"q1">>, [{<<"x-match">>, longstr, <<"all">>},
                            {<<"team">>, longstr, <<"^[Tt]eam\\d$">>},
                            {<<"region">>, longstr, <<"^eu-">>}]),
    assert_routed(Config, [{<<"team">>, longstr, <<"Team3">>},
                           {<<"region">>, longstr, <<"eu-west-1">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"team">>, longstr, <<"team7">>},
                           {<<"region">>, longstr, <<"eu-central-1">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"team">>, longstr, <<"Team3">>}], []),
    assert_routed(Config, [{<<"team">>, longstr, <<"Team12">>},
                           {<<"region">>, longstr, <<"eu-west-1">>}], []),
    assert_routed(Config, [{<<"team">>, longstr, <<"Team3">>},
                           {<<"region">>, longstr, <<"us-east-1">>}], []).

match_all_is_the_default(Config) ->
    bind(Config, <<"q1">>, [{<<"team">>, longstr, <<"^[Tt]eam\\d$">>}]),
    assert_routed(Config, [{<<"team">>, longstr, <<"Team3">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"team">>, longstr, <<"team7">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"team">>, longstr, <<"Team12">>}], []),
    assert_routed(Config, [{<<"team">>, longstr, <<"TEAM3">>}], []),
    assert_routed(Config, [{<<"team">>, longstr, <<"xTeam3">>}], []),
    assert_routed(Config, [{<<"other">>, longstr, <<"Team3">>}], []),
    assert_routed(Config, [], []).

match_any(Config) ->
    bind(Config, <<"q1">>, [{<<"x-match">>, longstr, <<"any">>},
                            {<<"team">>, longstr, <<"^ops$">>},
                            {<<"region">>, longstr, <<"^eu-">>}]),
    assert_routed(Config, [{<<"team">>, longstr, <<"ops">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"region">>, longstr, <<"eu-west-1">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"team">>, longstr, <<"ops">>},
                           {<<"region">>, longstr, <<"us-east-1">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"team">>, longstr, <<"dev">>},
                           {<<"region">>, longstr, <<"us-east-1">>}], []).

match_all_with_x(Config) ->
    bind(Config, <<"q1">>, [{<<"x-match">>, longstr, <<"all-with-x">>},
                            {<<"x-tenant">>, longstr, <<"^acme-\\d+$">>}]),
    assert_routed(Config, [{<<"x-tenant">>, longstr, <<"acme-42">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"x-tenant">>, longstr, <<"acme-x">>}], []),
    assert_routed(Config, [], []).

match_any_with_x(Config) ->
    bind(Config, <<"q1">>, [{<<"x-match">>, longstr, <<"any-with-x">>},
                            {<<"x-tenant">>, longstr, <<"^acme-">>},
                            {<<"team">>, longstr, <<"^dev$">>}]),
    assert_routed(Config, [{<<"x-tenant">>, longstr, <<"acme-x">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"team">>, longstr, <<"dev">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"x-tenant">>, longstr, <<"other">>},
                           {<<"team">>, longstr, <<"qa">>}], []).

x_arguments_are_skipped_without_x(Config) ->
    bind(Config, <<"q1">>, [{<<"x-match">>, longstr, <<"all">>},
                            {<<"x-tenant">>, longstr, <<"^acme-">>},
                            {<<"team">>, longstr, <<"^qa$">>}]),
    assert_routed(Config, [{<<"x-tenant">>, longstr, <<"other">>},
                           {<<"team">>, longstr, <<"qa">>}], [<<"q1">>]).

header_presence(Config) ->
    bind(Config, <<"q1">>, [{<<"team">>, void, undefined}]),
    assert_routed(Config, [{<<"team">>, longstr, <<"anything">>}], [<<"q1">>]),
    assert_routed(Config, [{<<"other">>, longstr, <<"anything">>}], []).

non_string_values(Config) ->
    bind(Config, <<"q1">>, [{<<"level">>, long, 5}]),
    assert_routed(Config, [{<<"level">>, long, 5}], [<<"q1">>]),
    assert_routed(Config, [{<<"level">>, long, 6}], []),
    assert_routed(Config, [{<<"level">>, longstr, <<"5">>}], []).

non_string_headers(Config) ->
    bind(Config, <<"q1">>, [{<<"level">>, longstr, <<"^[0-4]$">>}]),
    bind(Config, <<"q2">>, [{<<"enabled">>, longstr, <<"^true$">>}]),
    assert_routed(Config, [{<<"level">>, long, 3}], [<<"q1">>]),
    assert_routed(Config, [{<<"level">>, long, 7}], []),
    assert_routed(Config, [{<<"enabled">>, bool, true}], [<<"q2">>]),
    assert_routed(Config, [{<<"enabled">>, bool, false}], []).

excessive_backtracking(Config) ->
    bind(Config, <<"q1">>, [{<<"text">>, longstr, <<"^(\\w+\\s?)*$">>}]),
    Subject = <<(binary:copy(<<"a">>, 5000))/binary, "!">>,
    assert_routed(Config, [{<<"text">>, longstr, Subject}], []),
    assert_routed(Config, [{<<"text">>, longstr, <<"hello world">>}], [<<"q1">>]).

invalid_x_match(Config) ->
    assert_binding_rejected(Config, [{<<"x-match">>, longstr, <<"some">>}]).

invalid_pattern(Config) ->
    assert_binding_rejected(Config, [{<<"team">>, longstr, <<"^[Tt]eam(">>}]).

pattern_too_large(Config) ->
    assert_binding_rejected(Config, [{<<"team">>, longstr, binary:copy(<<"a">>, 513)}]).

%% -------------------------------------------------------------------
%% Helpers
%% -------------------------------------------------------------------

bind(Config, Q, Args) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, 0),
    #'queue.bind_ok'{} = amqp_channel:call(Ch, #'queue.bind'{queue = Q,
                                                             exchange = ?X,
                                                             arguments = Args}),
    rabbit_ct_client_helpers:close_channel(Ch).

assert_routed(Config, Headers, ExpectedQs) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, 0),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    amqp_channel:cast(Ch, #'basic.publish'{exchange = ?X},
                      #amqp_msg{props = #'P_basic'{headers = Headers},
                                payload = <<"payload">>}),
    true = amqp_channel:wait_for_confirms(Ch, 5),
    RoutedQs = [Q || Q <- ?QS, get_message(Ch, Q)],
    rabbit_ct_client_helpers:close_channel(Ch),
    ?assertEqual({Headers, ExpectedQs}, {Headers, RoutedQs}).

get_message(Ch, Q) ->
    case amqp_channel:call(Ch, #'basic.get'{queue = Q, no_ack = true}) of
        {#'basic.get_ok'{}, _} -> true;
        #'basic.get_empty'{} -> false
    end.

assert_binding_rejected(Config, Args) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, 0),
    ?assertExit({{shutdown, {server_initiated_close, ?PRECONDITION_FAILED, _}}, _},
                amqp_channel:call(Ch, #'queue.bind'{queue = <<"q1">>,
                                                    exchange = ?X,
                                                    arguments = Args})).
