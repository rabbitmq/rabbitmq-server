%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(http_provider_redirect_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("public_key/include/public_key.hrl").

-define(PROVIDER, rabbit_trust_store_http_provider).

all() ->
    [list_certs_follows_https_redirect,
     list_certs_refuses_redirect_to_http,
     load_cert_refuses_redirect_to_http].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started([ssl, inets, cowboy]),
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
    Dispatch = cowboy_router:compile([{'_', [{"/[...]", ?MODULE, #{}}]}]),
    {ok, _} = cowboy:start_clear(redirect_suite_http, [{port, 0}],
                                 #{env => #{dispatch => Dispatch}}),
    TLSOpts = [{port, 0} | [{K, V} || {K, V} <- ServerTLS,
                                      lists:member(K, [cert, key, cacerts])]],
    {ok, _} = cowboy:start_tls(redirect_suite_https, TLSOpts,
                               #{env => #{dispatch => Dispatch}}),
    HttpPort = ranch:get_port(redirect_suite_http),
    HttpsPort = ranch:get_port(redirect_suite_https),
    persistent_term:put(?MODULE, #{http_port => HttpPort}),
    [{https_url, "https://localhost:" ++ integer_to_list(HttpsPort)},
     {client_tls, [{verify, verify_peer},
                   {cacerts, proplists:get_value(cacerts, ClientTLS)}]} | Config].

end_per_suite(_Config) ->
    _ = cowboy:stop_listener(redirect_suite_http),
    _ = cowboy:stop_listener(redirect_suite_https),
    _ = persistent_term:erase(?MODULE),
    ok.

list_certs_follows_https_redirect(Config) ->
    ?assertMatch({ok, [], _},
                 ?PROVIDER:list_certs(provider_config("/moved", Config))).

list_certs_refuses_redirect_to_http(Config) ->
    ?assertMatch({error, {redirect_to_insecure_uri, "http:" ++ _}},
                 ?PROVIDER:list_certs(provider_config("/insecure", Config))).

load_cert_refuses_redirect_to_http(Config) ->
    ?assertMatch({error, {redirect_to_insecure_uri, "http:" ++ _}},
                 ?PROVIDER:load_cert(<<"id">>, [{path, "/insecure"}],
                                     provider_config("", Config))).

provider_config(Path, Config) ->
    [{url, ?config(https_url, Config) ++ Path},
     {ssl_options, ?config(client_tls, Config)}].

init(Req, State) ->
    #{http_port := HttpPort} = persistent_term:get(?MODULE),
    Reply = case cowboy_req:path(Req) of
                <<"/moved">> ->
                    cowboy_req:reply(301, #{<<"location">> => <<"/certs">>}, Req);
                <<"/certs">> ->
                    cowboy_req:reply(200, #{<<"content-type">> => <<"application/json">>},
                                     <<"{\"certificates\": []}">>, Req);
                <<"/insecure">> ->
                    Location = iolist_to_binary(["http://localhost:",
                                                 integer_to_list(HttpPort), "/certs"]),
                    cowboy_req:reply(302, #{<<"location">> => Location}, Req)
            end,
    {ok, Reply, State}.
