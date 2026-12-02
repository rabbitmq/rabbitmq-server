%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mgmt_oauth_token_proxy_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-compile(export_all).

-define(ENV_KEYS, [{rabbitmq_management, oauth_enabled},
                   {rabbitmq_management, oauth_client_id},
                   {rabbitmq_management, oauth_client_secret},
                   {rabbitmq_management, oauth_resource_servers},
                   {rabbitmq_auth_backend_oauth2, key_config},
                   {rabbitmq_auth_backend_oauth2, issuer},
                   {rabbitmq_auth_backend_oauth2, oauth_providers},
                   {rabbitmq_auth_backend_oauth2, resource_servers}]).

-define(CONNECTION, #{scheme => <<"http">>,
                      host => <<"backend">>,
                      port => 15672}).

all() ->
    [
     inject_client_secret_when_absent,
     does_not_override_client_secret_when_present,
     rewrite_replaces_only_token_endpoint,
     authority_without_forwarded_headers_describes_the_connection,
     forwarded_proto_selects_the_scheme_and_its_default_port,
     forwarded_host_may_carry_the_port,
     forwarded_port_wins_over_the_port_in_the_forwarded_host,
     forwarded_ipv6_host_keeps_its_brackets,
     connection_ipv6_host_keeps_its_brackets,
     rightmost_forwarded_value_wins,
     unusable_forwarded_scheme_falls_back_to_the_connection,
     unusable_forwarded_host_falls_back_to_the_connection,
     unusable_forwarded_port_falls_back_to_the_connection,
     invalid_utf8_forwarded_values_fall_back_to_the_connection,
     out_of_range_port_in_the_forwarded_host_is_ignored,
     forwarded_host_without_a_forwarded_proto_keeps_the_listener_port,
     resource_server_is_reached_with_the_tls_options_of_its_own_provider,
     each_resource_server_uses_the_tls_options_of_its_own_provider,
     resource_server_without_a_provider_id_uses_the_default_provider,
     resource_server_with_an_undefined_provider_is_not_served
    ].

init_per_testcase(_, Config) ->
    Saved = [{App, Key, application:get_env(App, Key)}
             || {App, Key} <- ?ENV_KEYS],
    application:set_env(rabbitmq_management, oauth_enabled, true),
    application:set_env(rabbitmq_management, oauth_client_id, "rabbitmq"),
    application:set_env(rabbitmq_management, oauth_client_secret, "s3cret"),
    application:set_env(rabbitmq_auth_backend_oauth2, key_config,
                        [{peer_verification, verify_none}]),
    application:set_env(rabbitmq_auth_backend_oauth2, issuer,
                        "https://default.example"),
    application:set_env(rabbitmq_auth_backend_oauth2, oauth_providers,
        #{<<"a">> => [{issuer, "https://a.example"},
                      {https, [{verify, verify_peer},
                               {cacertfile, "/a/ca.pem"}]}],
          <<"b">> => [{issuer, "https://b.example"},
                      {https, [{verify, verify_peer},
                               {cacertfile, "/b/ca.pem"}]}]}),
    [{saved_env, Saved} | Config].

end_per_testcase(_, Config) ->
    [case Value of
         {ok, V} -> application:set_env(App, Key, V);
         undefined -> application:unset_env(App, Key)
     end || {App, Key, Value} <- ?config(saved_env, Config)],
    ok.

set_resource_servers(Servers) ->
    application:set_env(rabbitmq_management, oauth_resource_servers,
                        maps:map(fun(_, _) -> [] end, Servers)),
    application:set_env(rabbitmq_auth_backend_oauth2, resource_servers, Servers).

ssl_options({ok, _Secret, _URL, HttpOpts, _DiscoveryOpts}) ->
    proplists:get_value(ssl, HttpOpts).

resource_server_is_reached_with_the_tls_options_of_its_own_provider(_Config) ->
    set_resource_servers(#{<<"rs">> => [{oauth_provider_id, <<"a">>}]}),
    Result = rabbit_mgmt_oauth_token_proxy:resolve(<<"rs">>),
    ?assertMatch({ok, <<"s3cret">>,
                  <<"https://a.example/.well-known/openid-configuration">>,
                  _, _}, Result),
    SslOptions = ssl_options(Result),
    ?assertEqual(verify_peer, proplists:get_value(verify, SslOptions)),
    ?assertEqual("/a/ca.pem", proplists:get_value(cacertfile, SslOptions)).

each_resource_server_uses_the_tls_options_of_its_own_provider(_Config) ->
    set_resource_servers(#{<<"rs-a">> => [{oauth_provider_id, <<"a">>}],
                           <<"rs-b">> => [{oauth_provider_id, <<"b">>}]}),
    ResultA = rabbit_mgmt_oauth_token_proxy:resolve(<<"rs-a">>),
    ResultB = rabbit_mgmt_oauth_token_proxy:resolve(<<"rs-b">>),
    ?assertEqual("/a/ca.pem",
                 proplists:get_value(cacertfile, ssl_options(ResultA))),
    ?assertEqual("/b/ca.pem",
                 proplists:get_value(cacertfile, ssl_options(ResultB))),
    ?assertMatch({ok, _, <<"https://b.example/", _/binary>>, _, _}, ResultB).

resource_server_without_a_provider_id_uses_the_default_provider(_Config) ->
    set_resource_servers(#{<<"rs">> => []}),
    Result = rabbit_mgmt_oauth_token_proxy:resolve(<<"rs">>),
    ?assertMatch({ok, _,
                  <<"https://default.example/.well-known/openid-configuration">>,
                  _, _}, Result),
    ?assertEqual(verify_none, proplists:get_value(verify, ssl_options(Result))).

resource_server_with_an_undefined_provider_is_not_served(_Config) ->
    set_resource_servers(#{<<"rs">> => [{oauth_provider_id, <<"missing">>}]}),
    ?assertMatch({error, _}, rabbit_mgmt_oauth_token_proxy:resolve(<<"rs">>)).

inject_client_secret_when_absent(_Config) ->
    Params = [{<<"grant_type">>, <<"authorization_code">>},
              {<<"code">>, <<"abc">>}],
    Result = rabbit_mgmt_oauth_token_proxy:inject_client_secret(Params, <<"s3cret">>),
    ?assertEqual(<<"s3cret">>,
                 proplists:get_value(<<"client_secret">>, Result)),
    ?assertEqual(<<"abc">>, proplists:get_value(<<"code">>, Result)).

does_not_override_client_secret_when_present(_Config) ->
    Params = [{<<"grant_type">>, <<"refresh_token">>},
              {<<"client_secret">>, <<"from-client">>}],
    Result = rabbit_mgmt_oauth_token_proxy:inject_client_secret(Params, <<"s3cret">>),
    ?assertEqual(<<"from-client">>,
                 proplists:get_value(<<"client_secret">>, Result)).

rewrite_replaces_only_token_endpoint(_Config) ->
    Metadata = rabbit_json:encode(#{
        <<"issuer">> => <<"https://idp">>,
        <<"authorization_endpoint">> => <<"https://idp/authorize">>,
        <<"token_endpoint">> => <<"https://idp/token">>,
        <<"jwks_uri">> => <<"https://idp/keys">>}),
    Proxy = <<"https://rabbit/js/oidc-oauth/token-endpoint/rabbitmq">>,
    Rewritten = rabbit_json:decode(
        rabbit_mgmt_oauth_token_proxy:rewrite_token_endpoint(Metadata, Proxy)),
    ?assertEqual(Proxy, maps:get(<<"token_endpoint">>, Rewritten)),
    ?assertEqual(<<"https://idp/authorize">>,
                 maps:get(<<"authorization_endpoint">>, Rewritten)),
    ?assertEqual(<<"https://idp/keys">>, maps:get(<<"jwks_uri">>, Rewritten)).

authority_without_forwarded_headers_describes_the_connection(_Config) ->
    ?assertEqual(<<"http://backend:15672">>, authority(#{})).

forwarded_proto_selects_the_scheme_and_its_default_port(_Config) ->
    ?assertEqual(<<"https://backend">>, authority(#{proto => <<"https">>})),
    ?assertEqual(<<"https://proxy.com">>,
                 authority(#{proto => <<"https">>, host => <<"proxy.com">>})),
    ?assertEqual(<<"https://proxy.com">>,
                 authority(#{proto => <<"HTTPS">>, host => <<"proxy.com">>})).

forwarded_host_may_carry_the_port(_Config) ->
    ?assertEqual(<<"https://proxy.com:8443">>,
                 authority(#{proto => <<"https">>, host => <<"proxy.com:8443">>})).

forwarded_port_wins_over_the_port_in_the_forwarded_host(_Config) ->
    ?assertEqual(<<"https://proxy.com:8443">>,
                 authority(#{proto => <<"https">>, host => <<"proxy.com:443">>,
                             port => <<"8443">>})).

forwarded_ipv6_host_keeps_its_brackets(_Config) ->
    ?assertEqual(<<"https://[::1]:8443">>,
                 authority(#{proto => <<"https">>, host => <<"[::1]:8443">>})),
    ?assertEqual(<<"https://[::1]">>,
                 authority(#{proto => <<"https">>, host => <<"[::1]">>})).

%% cowboy_req:host/1 returns an IPv6 literal already bracketed.
connection_ipv6_host_keeps_its_brackets(_Config) ->
    Connection = #{scheme => <<"http">>, host => <<"[::1]">>, port => 15672},
    ?assertEqual(<<"http://[::1]:15672">>,
                 iolist_to_binary(
                   rabbit_mgmt_oauth_token_proxy:external_authority(Connection, #{}))).

rightmost_forwarded_value_wins(_Config) ->
    ?assertEqual(<<"https://proxy.com">>,
                 authority(#{proto => <<"http, https">>,
                             host => <<"evil.example.com, proxy.com">>})),
    ?assertEqual(<<"https://proxy.com:8443">>,
                 authority(#{proto => <<"https">>, host => <<"proxy.com">>,
                             port => <<"1, 8443">>})).

unusable_forwarded_scheme_falls_back_to_the_connection(_Config) ->
    ?assertEqual(<<"http://proxy.com:15672">>,
                 authority(#{proto => <<"javascript">>, host => <<"proxy.com">>})),
    ?assertEqual(<<"http://proxy.com:15672">>,
                 authority(#{proto => <<>>, host => <<"proxy.com">>})).

unusable_forwarded_host_falls_back_to_the_connection(_Config) ->
    Unusable = [<<>>, <<"evil.com/x">>, <<"evil.com?a=b">>, <<"evil.com#f">>,
                <<"good.com@evil.com">>, <<"a.com:xx">>, <<"a b">>, <<"[::1">>],
    [?assertEqual(<<"https://backend">>,
                  authority(#{proto => <<"https">>, host => Host}))
     || Host <- Unusable].

unusable_forwarded_port_falls_back_to_the_connection(_Config) ->
    [?assertEqual(<<"http://backend:15672">>, authority(#{port => Port}))
     || Port <- [<<>>, <<"abc">>, <<"0">>, <<"99999">>]].

out_of_range_port_in_the_forwarded_host_is_ignored(_Config) ->
    [?assertEqual(<<"https://proxy.com">>,
                  authority(#{proto => <<"https">>, host => Host}))
     || Host <- [<<"proxy.com:99999">>, <<"proxy.com:0">>]].

%% The listener port is not the one the browser used, but without a
%% trusted-proxy setting nothing better can be inferred.
forwarded_host_without_a_forwarded_proto_keeps_the_listener_port(_Config) ->
    ?assertEqual(<<"http://proxy.com:15672">>,
                 authority(#{host => <<"proxy.com">>})).

invalid_utf8_forwarded_values_fall_back_to_the_connection(_Config) ->
    [?assertEqual(<<"http://backend:15672">>, authority(Forwarded))
     || Forwarded <- [#{proto => <<128>>}, #{host => <<128>>},
                      #{port => <<128>>}, #{host => <<"a", 255, ".com">>}]].

authority(Forwarded) ->
    iolist_to_binary(
      rabbit_mgmt_oauth_token_proxy:external_authority(?CONNECTION, Forwarded)).
