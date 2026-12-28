%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-compile(export_all).

all() -> [ encoding,
           mqtt_client_properties_are_not_truncated,
           amqp091_client_properties_are_not_truncated,
           parameter_set_value_is_dropped,
           parameter_set_value_is_included_when_enabled ].

mqtt_client_properties_are_not_truncated(_) ->
    UserProperty = {user_property, table,
                    [{<<"device-model">>, longstr, <<"thermostat-v2">>},
                     {<<"firmware-version">>, longstr, <<"2.4.1">>}]},
    ClientId = {client_id, longstr,
                <<"urn:uuid:52baad43-112c-4f6e-9a3b-0123456789ab">>},
    Expected = [<<"{user_property,table,"
                  "[{<<\"device-model\">>,longstr,<<\"thermostat-v2\">>},"
                  "{<<\"firmware-version\">>,longstr,<<\"2.4.1\">>}]}">>,
                <<"{client_id,longstr,"
                  "<<\"urn:uuid:52baad43-112c-4f6e-9a3b-0123456789ab\">>}">>],
    Props = [UserProperty, ClientId],
    ?assertEqual(Expected, client_properties_header(Props)),
    ?assertEqual({list, [{utf8, V} || V <- Expected]},
                 rabbit_exchange_type_event:to_message_annotation_val(Props)).

amqp091_client_properties_are_not_truncated(_) ->
    Props = [{<<"product">>, longstr, <<"RabbitMQ">>},
             {<<"platform">>, longstr, <<"Erlang/OTP 27">>},
             {<<"capabilities">>, table,
              [{<<"publisher_confirms">>, bool, true},
               {<<"consumer_cancel_notify">>, bool, true},
               {<<"connection.blocked">>, bool, true},
               {<<"authentication_failure_close">>, bool, true}]},
             {<<"connection_name">>, longstr, <<"orders-service-7f9c4d5b8-x2kqp">>}],
    ?assertEqual(
       [<<"{<<\"product\">>,longstr,<<\"RabbitMQ\">>}">>,
        <<"{<<\"platform\">>,longstr,<<\"Erlang/OTP 27\">>}">>,
        <<"{<<\"capabilities\">>,table,"
          "[{<<\"publisher_confirms\">>,bool,true},"
          "{<<\"consumer_cancel_notify\">>,bool,true},"
          "{<<\"connection.blocked\">>,bool,true},"
          "{<<\"authentication_failure_close\">>,bool,true}]}">>,
        <<"{<<\"connection_name\">>,longstr,"
          "<<\"orders-service-7f9c4d5b8-x2kqp\">>}">>],
       client_properties_header(Props)).

client_properties_header(Props) ->
    [{<<"client_properties">>, array, Vals}] =
        rabbit_exchange_type_event:fmt_proplist([{client_properties, Props}]),
    [V || {longstr, V} <- Vals].

parameter_set_value_is_dropped(_) ->
    Props = [{name, <<"p">>},
             {value, [{<<"src-uri">>, <<"amqp://u:secret@host">>}]},
             {user_who_performed_action, <<"guest">>}],
    ?assertEqual([{name, <<"p">>}, {user_who_performed_action, <<"guest">>}],
                 rabbit_exchange_type_event:event_props(parameter_set, Props)),
    ?assertEqual(Props,
                 rabbit_exchange_type_event:event_props(queue_created, Props)).

parameter_set_value_is_included_when_enabled(_) ->
    Props = [{name, <<"p">>},
             {value, [{<<"src-uri">>, <<"amqp://u:secret@host">>}]}],
    ok = application:set_env(rabbitmq_event_exchange, runtime_parameters_include_value, true),
    try
        ?assertEqual(Props,
                     rabbit_exchange_type_event:event_props(parameter_set, Props)),
        ok = application:set_env(rabbitmq_event_exchange, runtime_parameters_include_value, "true"),
        ?assertEqual([{name, <<"p">>}],
                     rabbit_exchange_type_event:event_props(parameter_set, Props))
    after
        application:unset_env(rabbitmq_event_exchange, runtime_parameters_include_value)
    end.

encoding(_) ->
    T = fun (In, Exp) ->
                ?assertEqual(
                   lists:sort(rabbit_exchange_type_event:fmt_proplist(In)),
                   lists:sort(Exp))
        end,
    T([{name, <<"test">>}],
      [{<<"name">>, longstr, <<"test">>}]),
    T([{name, rabbit_misc:r(<<"/">>, exchange, <<"test">>)}],
      [{<<"name">>, longstr, <<"test">>},
       {<<"vhost">>, longstr, <<"/">>}]),
    T([{name,     <<"test">>},
       {number,   1},
       {real,     1.0},
       {bool,     true},
       {atom,     hydrogen},
       {weird,    {1,2,3,[a|1],"a"}},
       {list,     [1,2,[a,b]]},
       {proplist, [{foo, a},
                   {bar, [{baz,  b},
                          {bash, c}]}]}
      ],
      [{<<"name">>,     longstr, <<"test">>},
       {<<"number">>,   long,    1},
       {<<"real">>,     float,   1.0},
       {<<"bool">>,     bool,    true},
       {<<"atom">>,     longstr, <<"hydrogen">>},
       {<<"weird">>,    longstr, <<"{1,2,3,[a|1],\"a\"}">>},
       {<<"list">>,     array,   [{long,  1},
                                  {long,  2},
                                  {array, [{longstr, <<"a">>},
                                           {longstr, <<"b">>}]}]},
       {<<"proplist">>, table,
        [{<<"bar">>, table,   [{<<"bash">>, longstr, <<"c">>},
                               {<<"baz">>, longstr, <<"b">>}]},
         {<<"foo">>, longstr, <<"a">>}]}
      ]),
    ok.
