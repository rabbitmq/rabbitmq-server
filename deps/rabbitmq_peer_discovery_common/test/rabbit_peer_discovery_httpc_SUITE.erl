%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_peer_discovery_httpc_SUITE).

-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("public_key/include/public_key.hrl").

all() ->
    [
     redact_headers_redacts_sensitive_headers_case_insensitively,
     redact_headers_preserves_non_tuple_entries,
     redact_headers_redacts_binary_and_atom_header_names,
     {group, redirects}
    ].

groups() ->
    [{redirects, [], [get_follows_http_redirect,
                      get_refuses_https_to_http_redirect,
                      put_is_not_redirected]}].

init_per_group(redirects, Config) ->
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
    [{server_tls, [{verify, verify_none} | ServerTLS]},
     {client_tls, [{verify, verify_peer},
                   {cacerts, proplists:get_value(cacerts, ClientTLS)}]} | Config].

end_per_group(_, Config) ->
    Config.

redact_headers_redacts_sensitive_headers_case_insensitively(_Config) ->
    Headers = [{"X-Consul-Token", "token-value"},
               {"aUtHoRiZaTiOn", "******"},
               {"Content-Type", "application/json"}],
    Redacted = rabbit_peer_discovery_httpc:redact_headers(Headers),
    ?assertEqual("[redacted]", proplists:get_value("X-Consul-Token", Redacted)),
    ?assertEqual("[redacted]", proplists:get_value("aUtHoRiZaTiOn", Redacted)),
    ?assertEqual("application/json", proplists:get_value("Content-Type", Redacted)).

redact_headers_preserves_non_tuple_entries(_Config) ->
    Headers = [nodelay,
               {"Authorization", "******"}],
    Redacted = rabbit_peer_discovery_httpc:redact_headers(Headers),
    ?assertEqual([nodelay,
                  {"Authorization", "[redacted]"}],
                 Redacted).

redact_headers_redacts_binary_and_atom_header_names(_Config) ->
    Headers = [{<<"authorization">>, "******"},
               {'X-Consul-Token', "token-value"}],
    ?assertEqual([{<<"authorization">>, "[redacted]"},
                  {'X-Consul-Token', "[redacted]"}],
                 rabbit_peer_discovery_httpc:redact_headers(Headers)).

get_follows_http_redirect(Config) ->
    HttpPort = start_server(gen_tcp, [], #{"/a" => "HTTP/1.1 302 Found\r\nlocation: /b\r\n",
                                         "/b" => "HTTP/1.1 200 OK\r\n"
                                                 "content-type: application/json\r\n"},
                            <<"{\"key\": 1}">>, Config),
    ?assertEqual({ok, #{<<"key">> => 1}},
                 rabbit_peer_discovery_httpc:get("http", "localhost", HttpPort, "/a",
                                                 [], [], [])).

get_refuses_https_to_http_redirect(Config) ->
    HttpPort = start_server(gen_tcp, [], #{}, <<>>, Config),
    Location = "http://localhost:" ++ integer_to_list(HttpPort) ++ "/b",
    HttpsPort = start_server(ssl, ?config(server_tls, Config),
                             #{"/a" => "HTTP/1.1 302 Found\r\nlocation: " ++ Location ++ "\r\n"},
                             <<>>, Config),
    {error, Reason} = rabbit_peer_discovery_httpc:get(
                        "https", "localhost", HttpsPort, "/a", [], [],
                        [{ssl, ?config(client_tls, Config)}]),
    ?assertNotEqual(nomatch, string:find(Reason, "redirect_to_insecure_uri")),
    ?assertEqual([], requested_paths()).

put_is_not_redirected(Config) ->
    HttpPort = start_server(gen_tcp, [], #{"/a" => "HTTP/1.1 307 Temporary Redirect\r\n"
                                                   "location: /b\r\n"},
                            <<>>, Config),
    ?assertEqual({error, "307"},
                 rabbit_peer_discovery_httpc:put("http", "localhost", HttpPort, "/a",
                                                 [], [], [], <<"body">>)),
    ?assertEqual([], requested_paths()).

start_server(Mod, Opts, Routes, Body, _Config) ->
    Tester = self(),
    {ok, LSock} = Mod:listen(0, [binary, {active, false}, {reuseaddr, true},
                                 {ip, {127, 0, 0, 1}} | Opts]),
    {ok, {_, Port}} = case Mod of
                          gen_tcp -> inet:sockname(LSock);
                          ssl -> ssl:sockname(LSock)
                      end,
    Pid = spawn_link(fun() -> serve(Mod, LSock, Routes, Body, Tester) end),
    ok = Mod:controlling_process(LSock, Pid),
    Port.

serve(Mod, LSock, Routes, Body, Tester) ->
    {ok, Sock} = accept(Mod, LSock),
    {ok, Data} = Mod:recv(Sock, 0, 5000),
    [_, Path | _] = binary:split(Data, <<" ">>, [global]),
    Tester ! {requested, binary_to_list(Path)},
    Status = maps:get(binary_to_list(Path), Routes, "HTTP/1.1 404 Not Found\r\n"),
    ok = Mod:send(Sock, [Status, "content-length: ", integer_to_list(byte_size(Body)),
                         "\r\nconnection: close\r\n\r\n", Body]),
    ok = Mod:close(Sock),
    serve(Mod, LSock, Routes, Body, Tester).

accept(gen_tcp, LSock) ->
    gen_tcp:accept(LSock);
accept(ssl, LSock) ->
    {ok, Sock} = ssl:transport_accept(LSock),
    ssl:handshake(Sock).

requested_paths() ->
    receive
        {requested, "/a"} -> requested_paths();
        {requested, Path} -> [Path | requested_paths()]
    after 200 ->
        []
    end.
