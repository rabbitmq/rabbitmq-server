%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_definitions_import_https_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("public_key/include/public_key.hrl").

-compile(export_all).

all() ->
    [
      {group, parallel_tests}
    ].

groups() ->
    [
      {parallel_tests, [parallel], [
          tls_options_explicit_ssl_options,
          tls_options_default_when_absent,
          tls_options_default_when_empty_proplist,
          tls_options_single_override,
          tls_options_map_input,
          redirect_to_http_is_refused,
          redirect_without_location_is_an_error
        ]}
    ].


tls_options_explicit_ssl_options(_Config) ->
    MyOpts = [{verify, verify_none}, {versions, ['tlsv1.3']}],
    Proplist = [{url, "https://example.com/defs.json"},
                {ssl_options, MyOpts}],
    MyOpts = rabbit_definitions_import_https:tls_options_or_default(Proplist),
    passed.

tls_options_default_when_absent(_Config) ->
    Proplist = [{url, "https://example.com/defs.json"}],
    Result = rabbit_definitions_import_https:tls_options_or_default(Proplist),
    ?assertEqual(error, proplists:get_value(log_level, Result)),
    ?assertEqual(['tlsv1.2'], proplists:get_value(versions, Result)),
    passed.

tls_options_default_when_empty_proplist(_Config) ->
    Result = rabbit_definitions_import_https:tls_options_or_default([]),
    ?assertEqual(error, proplists:get_value(log_level, Result)),
    ?assertEqual(['tlsv1.2'], proplists:get_value(versions, Result)),
    passed.

tls_options_single_override(_Config) ->
    MyOpts = [{verify, verify_none}],
    Proplist = [{url, "https://example.com/defs.json"},
                {ssl_options, MyOpts}],
    MyOpts = rabbit_definitions_import_https:tls_options_or_default(Proplist),
    passed.

tls_options_map_input(_Config) ->
    MyOpts = #{verify => verify_none, versions => ['tlsv1.3']},
    Proplist = #{url => "https://example.com/defs.json",
                 ssl_options => MyOpts},
    MyOpts = rabbit_definitions_import_https:tls_options_or_default(Proplist),
    passed.

redirect_to_http_is_refused(_Config) ->
    Target = "http://localhost:1/defs.json",
    ?assertMatch({error, {could_not_read_defs,
                          {_, {redirect_to_insecure_uri, Target}}}},
                 load_with_response(["HTTP/1.1 302 Found\r\nlocation: ", Target,
                                     "\r\ncontent-length: 0\r\n\r\n"])),
    passed.

redirect_without_location_is_an_error(_Config) ->
    ?assertMatch({error, {could_not_read_defs, {_, _}}},
                 load_with_response("HTTP/1.1 302 Found\r\n"
                                    "content-length: 0\r\n\r\n")),
    passed.

load_with_response(Response) ->
    {ok, _} = application:ensure_all_started([ssl, inets]),
    #{server_config := ServerTLS, client_config := ClientTLS} =
        public_key:pkix_test_data(
          #{server_chain => #{root => [{key, {rsa, 2048, 65537}}],
                              peer => [{key, {rsa, 2048, 65537}},
                                       {extensions,
                                        [#'Extension'{
                                            extnID = ?'id-ce-subjectAltName',
                                            extnValue = [{dNSName, "localhost"}],
                                            critical = false}]}]},
            client_chain => #{root => [{key, {rsa, 2048, 65537}}],
                              peer => [{key, {rsa, 2048, 65537}}]}}),
    {ok, LSock} = ssl:listen(0, [binary, {active, false}, {reuseaddr, true},
                                 {ip, {127, 0, 0, 1}}, {verify, verify_none}
                                 | ServerTLS]),
    {ok, {_, Port}} = ssl:sockname(LSock),
    Server = spawn_link(fun() -> respond_once(LSock, Response) end),
    ok = ssl:controlling_process(LSock, Server),
    rabbit_definitions_import_https:load(
      [{url, "https://localhost:" ++ integer_to_list(Port) ++ "/defs.json"},
       {ssl_options, [{verify, verify_peer},
                      {cacerts, proplists:get_value(cacerts, ClientTLS)}]}]).

respond_once(LSock, Response) ->
    {ok, Sock0} = ssl:transport_accept(LSock),
    {ok, Sock} = ssl:handshake(Sock0),
    {ok, _Request} = ssl:recv(Sock, 0, 5000),
    ok = ssl:send(Sock, Response),
    receive after infinity -> ok end.
