%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mgmt_test_unit_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_management_agent/include/rabbit_mgmt_records.hrl").

-compile(export_all).

all() ->
    [
     {group, parallel_tests},
     {group, sequential_tests}
    ].

groups() ->
    [
     {parallel_tests, [parallel], [
                                   tokenise_test,
                                   pack_binding_test,
                                   default_restrictions,
                                   path_prefix_test,
                                   regex_dos_test,
                                   filter_by_field_test,
                                   has_json_extension_test,
                                   sort_list_test,
                                   list_range_test,
                                   static_path_info_validation_test
                                  ]},
     {sequential_tests, [], [
                              referrer_policy_header_set_when_configured,
                              referrer_policy_header_absent_when_not_configured,
                              allow_header_absent_on_non_405_when_hide_configured,
                              allow_header_present_on_405_when_hide_configured,
                              allow_header_present_on_200_when_not_configured
                             ]}
    ].

%% -------------------------------------------------------------------
%% Setup/teardown.
%% -------------------------------------------------------------------

init_per_group(_, Config) ->
    Config.

end_per_group(_, Config) ->
    Config.

init_per_testcase(_, Config) ->
  case application:get_all_env(rabbitmq_management) of
    {error, _} = Error -> Error;
    Env ->
      lists:foreach(fun({Key,_Value})->
          application:unset_env(rabbitmq_management, Key) end, Env),
      case application:get_all_env(rabbitmq_auth_backend_oauth2) of
        {error, _} = Error -> Error;
        Env2 -> lists:foreach(fun({Key,_Value})->
            application:unset_env(rabbitmq_auth_backend_oauth2, Key) end, Env2)
      end
  end,
  Config.



%% -------------------------------------------------------------------
%% Test cases.
%% -------------------------------------------------------------------

tokenise_test(_Config) ->
    [] = rabbit_mgmt_format:tokenise(""),
    ["foo"] = rabbit_mgmt_format:tokenise("foo"),
    ["foo", "bar"] = rabbit_mgmt_format:tokenise("foo~bar"),
    ["foo", "", "bar"] = rabbit_mgmt_format:tokenise("foo~~bar"),
    ["foo"] = rabbit_mgmt_format:tokenise("foo~"),
    [""] = rabbit_mgmt_format:tokenise("~"),
    ["", ""] = rabbit_mgmt_format:tokenise("~~"),
    Long = lists:duplicate(200_000, $~),
    200_000 = length(rabbit_mgmt_format:tokenise(Long)),
    ok.

pack_binding_test(_Config) ->
    assert_binding(<<"~">>,
                   <<"">>, []),
    assert_binding(<<"foo">>,
                   <<"foo">>, []),
    assert_binding(<<"foo%7Ebar%2Fbash">>,
                   <<"foo~bar/bash">>, []),
    assert_binding(<<"foo%7Ebar%7Ebash">>,
                   <<"foo~bar~bash">>, []),
    ok.

path_prefix_test(_Config) ->
    Got0 = rabbit_mgmt_util:get_path_prefix(),
    ?assertEqual("", Got0),

    Pfx0 = "/custom-prefix",
    application:set_env(rabbitmq_management, path_prefix, Pfx0),
    Got1 = rabbit_mgmt_util:get_path_prefix(),
    ?assertEqual(Pfx0, Got1),

    Pfx1 = "custom-prefix",
    application:set_env(rabbitmq_management, path_prefix, Pfx1),
    Got2 = rabbit_mgmt_util:get_path_prefix(),
    ?assertEqual(Pfx0, Got2),

    Pfx2 = <<"custom-prefix">>,
    application:set_env(rabbitmq_management, path_prefix, Pfx2),
    Got3 = rabbit_mgmt_util:get_path_prefix(),
    ?assertEqual(Pfx0, Got3).

default_restrictions(_) ->
    ?assertEqual(false, rabbit_mgmt_features:is_op_policy_updating_disabled()).

regex_dos_test(_) ->
    %% Verify that a normal regex still works
    NormalRegex = "^test-queue$",
    ?assertEqual(true, rabbit_mgmt_util:maybe_filter_by_keyword(
        name, NormalRegex, [{name, <<"test-queue">>}], "true")),
    ?assertEqual(false, rabbit_mgmt_util:maybe_filter_by_keyword(
        name, NormalRegex, [{name, <<"other-queue">>}], "true")),

    %% A catastrophic backtracking regex hits the match limit on non-matching input
    %% and returns {error, _}. The mitigation maps this to false instead of hanging.
    EvilRegex = "^(a+)+$",
    TargetString = <<"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaac">>,
    ?assertEqual(false, rabbit_mgmt_util:maybe_filter_by_keyword(
        name, EvilRegex, [{name, TargetString}], "true")).

filter_by_field_test(_) ->
    Item = [{name, <<"127.0.0.1:50000 -> 127.0.0.1:5672">>},
            {channels, 3},
            {node, 'rabbit@host-1'},
            {state, undefined},
            {peer_cert_subject, ''},
            {recv_oct_details, [{rate, 0.5}]},
            {arguments, #{<<"long">> => <<(binary:copy(<<"a">>, 1024))/binary, "b">>,
                          <<"max">> => binary:copy(<<"a">>, 1024),
                          <<"large">> => binary:copy(<<"a">>, 1_000_000),
                          <<"utf8">> => <<"Zürich-ORCHARD"/utf8, 16#FF>>}},
            {client_properties,
             #{<<"some_custom_property">> => <<"(zone-a) orchard-1:5672">>,
               <<"product">> => <<"apples">>,
               <<"ratio">> => 1.25,
               <<"capabilities">> => #{<<"publisher_confirms">> => true},
               <<"array">> => [<<"a">>, <<"b">>]}}],
    F = fun(Field, Value, UseRegex) ->
                Path = [list_to_binary(K) || K <- string:lexemes(Field, ".")],
                rabbit_mgmt_util:maybe_filter_by_keyword(Path, Value, Item, UseRegex)
        end,
    ?assertEqual(true, F("name", "50000", "false")),
    ?assertEqual(true, rabbit_mgmt_util:maybe_filter_by_keyword(
                         name, "50000", Item, "false")),
    ?assertEqual(true, F("client_properties.some_custom_property", "ORCHARD", "false")),
    ?assertEqual(false, F("client_properties.some_custom_property", "greenhouse", "false")),
    ?assertEqual(true, F("client_properties.some_custom_property", "^\\(zone-a\\) orchard", "true")),
    ?assertEqual(true, F("client_properties.product", "^apples$", "true")),
    ?assertEqual(false, F("client_properties.product", "^apple$", "true")),
    ?assertEqual(true, F("client_properties.capabilities.publisher_confirms", "true", "false")),
    ?assertEqual(true, F("channels", "^3$", "true")),
    ?assertEqual(true, F("node", "rabbit@host-1", "false")),
    ?assertEqual(true, F("recv_oct_details.rate", "^0\\.5$", "true")),
    ?assertEqual(true, F("client_properties.ratio", "1.25", "false")),
    ?assertEqual(false, F("state", "undefined", "false")),
    ?assertEqual(false, F("peer_cert_subject", "^$", "true")),
    ?assertEqual(false, F("client_properties.missing", "x", "false")),
    ?assertEqual(false, F("missing.deeper", "x", "false")),
    ?assertEqual(false, F("client_properties.capabilities", "x", "false")),
    ?assertEqual(false, F("client_properties.array", "a", "false")),
    ?assertEqual(false, F("name.nested", "x", "false")),

    ?assertEqual(true, F("arguments.long", lists:duplicate(1024, $A), "false")),
    ?assertEqual(false, F("arguments.long", "b", "false")),
    ?assertEqual(false, F("arguments.long", "b$", "true")),
    ?assertEqual(false, F("arguments.long", "^a{1024}b$", "true")),
    {Micros, false} = timer:tc(fun() -> F("arguments.large", "a{1000}[yz]", "true") end),
    ?assert(Micros < 100_000),
    ?assertEqual(true, F("arguments.max", "^a+$", "true")),
    ?assertEqual(false, F("arguments.max", "(", "true")),

    ?assertEqual(true, F("arguments.utf8", "orchard", "false")),
    ?assertEqual(true, F("arguments.utf8", binary_to_list(<<"zürich"/utf8>>), "false")),
    ?assertEqual(false, F("arguments.utf8", binary_to_list(<<"ZÜRICH"/utf8>>), "false")),

    MqttItem = [{name, <<"[::1]:59091 -> [::1]:1883">>},
                {client_properties, #{client_id => <<"mqtt-sensor-gateway">>,
                                      user_property => #{<<"region">> => <<"eu">>}}}],
    M = fun(Field, Value) ->
                Path = [list_to_binary(K) || K <- string:lexemes(Field, ".")],
                rabbit_mgmt_util:maybe_filter_by_keyword(Path, Value, MqttItem, "false")
        end,
    ?assertEqual(true, M("client_properties.client_id", "SENSOR")),
    ?assertEqual(false, M("client_properties.client_id", "orders")),
    ?assertEqual(true, M("client_properties.user_property.region", "eu")),
    UnknownKey = "no_such_key_" ++ integer_to_list(erlang:unique_integer([positive])),
    ?assertEqual(false, M("client_properties." ++ UnknownKey, "x")),
    ?assertError(badarg, list_to_existing_atom(UnknownKey)).

has_json_extension_test(_Config) ->
    %% Standard .json extension
    ?assert(rabbit_mgmt_wm_definitions:has_json_extension(<<"definitions.json">>)),
    %% Case-insensitive
    ?assert(rabbit_mgmt_wm_definitions:has_json_extension(<<"definitions.JSON">>)),
    ?assert(rabbit_mgmt_wm_definitions:has_json_extension(<<"definitions.Json">>)),
    %% Non-json extensions are rejected
    ?assertNot(rabbit_mgmt_wm_definitions:has_json_extension(<<"definitions.txt">>)),
    ?assertNot(rabbit_mgmt_wm_definitions:has_json_extension(<<"definitions">>)),
    %% The atom 'unknown' (no filename provided) is rejected
    ?assertNot(rabbit_mgmt_wm_definitions:has_json_extension(unknown)).

referrer_policy_header_set_when_configured(_Config) ->
    application:set_env(rabbitmq_management, headers,
                        [{referrer_policy, "no-referrer"}]),
    Req = rabbit_mgmt_headers:set_common_permission_headers(fake_req(), ?MODULE),
    RespHeaders = maps:get(resp_headers, Req),
    ?assertEqual(<<"no-referrer">>, maps:get(<<"referrer-policy">>, RespHeaders)).

referrer_policy_header_absent_when_not_configured(_Config) ->
    Req = rabbit_mgmt_headers:set_common_permission_headers(fake_req(), ?MODULE),
    RespHeaders = maps:get(resp_headers, Req),
    ?assertNot(maps:is_key(<<"referrer-policy">>, RespHeaders)).

allow_header_absent_on_non_405_when_hide_configured(_Config) ->
    application:set_env(rabbitmq_management, hide_http_allow_header, true),
    Headers = #{<<"allow">> => <<"GET, HEAD, PUT, DELETE, OPTIONS">>,
                <<"content-type">> => <<"application/json">>},
    Result = rabbit_cowboy_stream_h:maybe_strip_allow_header(200, Headers),
    ?assertNot(maps:is_key(<<"allow">>, Result)),
    ?assert(maps:is_key(<<"content-type">>, Result)).

allow_header_present_on_405_when_hide_configured(_Config) ->
    application:set_env(rabbitmq_management, hide_http_allow_header, true),
    Headers = #{<<"allow">> => <<"GET, HEAD, PUT, DELETE, OPTIONS">>},
    Result = rabbit_cowboy_stream_h:maybe_strip_allow_header(405, Headers),
    ?assert(maps:is_key(<<"allow">>, Result)).

allow_header_present_on_200_when_not_configured(_Config) ->
    application:unset_env(rabbitmq_management, hide_http_allow_header),
    Headers = #{<<"allow">> => <<"GET, HEAD, PUT, DELETE, OPTIONS">>},
    Result = rabbit_cowboy_stream_h:maybe_strip_allow_header(200, Headers),
    ?assert(maps:is_key(<<"allow">>, Result)).

%%--------------------------------------------------------------------

assert_binding(Packed, Routing, Args) ->
    case rabbit_mgmt_format:pack_binding_props(Routing, Args) of
        Packed ->
            ok;
        Act ->
            throw({pack, Routing, Args, expected, Packed, got, Act})
    end.

fake_req() ->
    #{
        resp_headers => #{},
        headers      => #{},
        method       => <<"GET">>,
        scheme       => <<"http">>,
        port         => 15672
    }.

sort_list_test(_Config) ->
    %% Duplicate keys in proplists (issue #11886)
    Item1 = [{name, <<"b">>}, {consumers, 1}, {consumers, 10}],
    Item2 = [{name, <<"a">>}, {consumers, 2}, {consumers, 20}],
    ?assertEqual([Item1, Item2], rabbit_mgmt_util:sort_list([Item1, Item2], ["consumers"])),
    %% First occurrence precedence matches JSON serialization
    Item3 = [{name, <<"c">>}, {consumers, 0}, {consumers, 99}],
    ?assertEqual([Item3, Item1, Item2], rabbit_mgmt_util:sort_list([Item1, Item2, Item3], ["consumers"])),
    %% Dotted traversal into scalar values
    ItemScalar = [{name, <<"d">>}, {messages, 10}],
    ?assertEqual([ItemScalar], rabbit_mgmt_util:sort_list([ItemScalar], ["messages.rate"])),
    %% Dotted traversal into lists of non-2-tuples
    ItemList = [{name, <<"e">>}, {tags, [<<"tag1">>, <<"tag2">>]}],
    ?assertEqual([ItemList], rabbit_mgmt_util:sort_list([ItemList], ["tags.foo"])),
    ok.

list_range_test(_Config) ->
    Req = fun(Age, Incr) ->
                  #{qs => iolist_to_binary(
                            io_lib:format("lengths_age=~b&lengths_incr=~b",
                                          [Age, Incr]))}
          end,
    {#range{}, no_range, no_range, no_range} = rabbit_mgmt_util:range(Req(600, 5)),
    {#range{}, no_range, no_range, no_range} = rabbit_mgmt_util:range_ceil(Req(600, 5)),
    {#range{}, no_range, no_range, no_range} = rabbit_mgmt_util:list_range(Req(300, 5)),
    {#range{}, no_range, no_range, no_range} = rabbit_mgmt_util:list_range_ceil(Req(300, 5)),
    {no_range, no_range, no_range, no_range} = rabbit_mgmt_util:list_range(#{qs => <<>>}),
    ?assertThrow({error, invalid_range_parameters, _},
                 rabbit_mgmt_util:list_range(Req(305, 5))),
    ?assertThrow({error, invalid_range_parameters, _},
                 rabbit_mgmt_util:list_range_ceil(Req(600, 5))),
    ok.

static_path_info_validation_test(_Config) ->
    V = fun rabbit_mgmt_wm_static:validate_path_info/1,
    ok = V([]),
    ok = V([<<"js">>, <<"main.js">>]),
    ok = V([binary:copy(<<"a">>, 255)]),
    error = V([binary:copy(<<"a">>, 256)]),
    error = V([<<"js">>, binary:copy(<<"a">>, 3604)]),
    error = V(lists:duplicate(5, binary:copy(<<"a">>, 255))),
    error = V([<<"..">>, <<"etc">>]),
    error = V([<<"a\\b">>]),
    ok.
