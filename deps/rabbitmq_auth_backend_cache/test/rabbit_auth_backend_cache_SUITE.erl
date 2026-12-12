%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(rabbit_auth_backend_cache_SUITE).

-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("common_test/include/ct.hrl").

-compile(export_all).

all() ->
    [
    authentication_response,
    authorization_response,
    access_response,
    cache_expiration,
    cache_expiration_topic,
    cache_hit_across_reconnections,
    deleted_user_is_not_served_from_cache,
    cleared_permissions_are_not_served_from_cache,
    expiry_timestamp_delegation,
    cache_entries_do_not_outlive_credentials,
    expiry_timestamp_of_different_authn_backend,
    unavailable_cached_backend_falls_through
    ].

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config, rabbit_ct_broker_helpers:setup_steps() ++
    [ fun setup_env/1 ]).

setup_env(Config) ->
    true = lists:member(rabbitmq_auth_backend_cache,
      rpc(Config, rabbit_plugins, active, [])),
    application:set_env(rabbit, auth_backends, [rabbit_auth_backend_cache]),

    Config.

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config, rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(access_response, Config) ->
    ok = rpc(Config, rabbit_auth_backend_internal, set_topic_permissions, [
        <<"guest">>, <<"/">>, <<"amq.topic">>, <<"^a">>, <<"^b">>, <<"acting-user">>
    ]),
    Config;
init_per_testcase(cache_hit_across_reconnections, Config) ->
    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(
           Config, rabbit_auth_backend_cache_counting_mock),
    ok = rpc(Config, rabbit_auth_backend_cache_counting_mock, init, []),
    ok = rpc(
      Config, application, set_env,
      [rabbitmq_auth_backend_cache, cached_backend,
       rabbit_auth_backend_cache_counting_mock]),
    ok = rpc(
      Config, application, set_env,
      [rabbit, auth_backends, [rabbit_auth_backend_cache]]),
    ok = rpc(Config, rabbit_auth_backend_cache, clear_cache, []),
    Config;
init_per_testcase(cache_entries_do_not_outlive_credentials, Config) ->
    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(
           Config, rabbit_auth_backend_cache_expiring_mock),
    ok = rpc(Config, rabbit_auth_backend_cache_expiring_mock, init, []),
    ok = rpc(
      Config, application, set_env,
      [rabbitmq_auth_backend_cache, cached_backend,
       rabbit_auth_backend_cache_expiring_mock]),
    ok = rpc(Config, rabbit_auth_backend_cache, clear_cache, []),
    Config;
init_per_testcase(expiry_timestamp_of_different_authn_backend, Config) ->
    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(
           Config, rabbit_auth_backend_cache_expiring_mock),
    ok = rpc(Config, rabbit_auth_backend_cache_expiring_mock, init, []),
    ok = rpc(
      Config, application, set_env,
      [rabbitmq_auth_backend_cache, cached_backend,
       {rabbit_auth_backend_cache_expiring_mock,
        rabbit_auth_backend_internal}]),
    ok = rpc(Config, rabbit_auth_backend_cache, clear_cache, []),
    Config;
init_per_testcase(unavailable_cached_backend_falls_through, Config) ->
    ok = rpc(
      Config, application, set_env,
      [rabbitmq_auth_backend_cache, cached_backend, oauth2]),
    ok = rpc(Config, rabbit_auth_backend_cache, clear_cache, []),
    Config;
init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(TestCase, Config) when TestCase == access_response;
                                        TestCase == cache_expiration_topic ->
    ok = rpc(Config, rabbit_auth_backend_internal, clear_topic_permissions, [
        <<"guest">>, <<"/">>, <<"acting-user">>
    ]),
    Config;
end_per_testcase(cache_expiration, Config) ->
    rabbit_ct_broker_helpers:change_password(Config, <<"guest">>, <<"guest">>),
    rabbit_ct_broker_helpers:set_full_permissions(Config, <<"/">>),
    Config;
end_per_testcase(TestCase, Config)
  when TestCase == cache_hit_across_reconnections;
       TestCase == expiry_timestamp_of_different_authn_backend ->
    %% Restore the default cached_backend defined in the application's
    %% PROJECT_ENV so that subsequent test cases are unaffected.
    ok = rpc(
      Config, application, set_env,
      [rabbitmq_auth_backend_cache, cached_backend,
       rabbit_auth_backend_internal]),
    ok = rpc(
      Config, application, set_env,
      [rabbit, auth_backends, [rabbit_auth_backend_internal]]),
    ok = rpc(Config, rabbit_auth_backend_cache, clear_cache, []),
    Config;
end_per_testcase(TestCase, Config)
  when TestCase == cache_entries_do_not_outlive_credentials;
       TestCase == unavailable_cached_backend_falls_through ->
    ok = rpc(
      Config, application, set_env,
      [rabbitmq_auth_backend_cache, cached_backend,
       rabbit_auth_backend_internal]),
    ok = rpc(Config, rabbit_auth_backend_cache, clear_cache, []),
    Config;
end_per_testcase(_TestCase, Config) ->
    Config.

deleted_user_is_not_served_from_cache(Config) ->
    User = <<"cached-then-deleted">>,
    AuthProps = [{password, <<"secret">>}],
    ok = rabbit_ct_broker_helpers:add_user(Config, User, <<"secret">>),
    {ok, _} = rpc(Config, rabbit_auth_backend_cache, user_login_authentication,
                  [User, AuthProps]),
    ok = rabbit_ct_broker_helpers:delete_user(Config, User),
    ok = rabbit_ct_helpers:await_condition(
           fun() ->
                   case rpc(Config, rabbit_auth_backend_cache,
                            user_login_authentication, [User, AuthProps]) of
                       {refused, _, _} -> true;
                       _ -> false
                   end
           end).

cleared_permissions_are_not_served_from_cache(Config) ->
    User = <<"cached-then-unauthorized">>,
    VHost = <<"/">>,
    ok = rabbit_ct_broker_helpers:add_user(Config, User, <<"secret">>),
    ok = rabbit_ct_broker_helpers:set_full_permissions(Config, User, VHost),
    {ok, Auth} = rpc(Config, rabbit_auth_backend_cache, user_login_authentication,
                     [User, [{password, <<"secret">>}]]),
    true = rpc(Config, rabbit_auth_backend_cache, check_vhost_access,
               [Auth, VHost, undefined]),
    ok = rpc(Config, rabbit_auth_backend_internal, clear_permissions,
             [User, VHost, <<"acting-user">>]),
    ok = rabbit_ct_helpers:await_condition(
           fun() ->
                   false =:= rpc(Config, rabbit_auth_backend_cache,
                                 check_vhost_access, [Auth, VHost, undefined])
           end),
    ok = rabbit_ct_broker_helpers:delete_user(Config, User).

authentication_response(Config) ->
    {ok, AuthRespOk} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    {ok, AuthRespOk} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    {refused, FailErr, FailArgs} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, [{password, <<"notguest">>}]]),
    {refused, FailErr, FailArgs} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"guest">>, [{password, <<"notguest">>}]]).

authorization_response(Config) ->
    AuthProps = [{password, <<"guest">>}],
    {ok, #auth_user{impl = Impl, tags = Tags}} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, AuthProps]),
    true = is_function(Impl),
    {ok, Impl, Tags} = rpc(Config,rabbit_auth_backend_internal, user_login_authorization, [<<"guest">>, AuthProps]),
    {ok, Impl, Tags} = rpc(Config,rabbit_auth_backend_cache, user_login_authorization, [<<"guest">>, AuthProps]),
    {refused, FailErr, FailArgs} = rpc(Config,rabbit_auth_backend_internal, user_login_authorization, [<<"nonguest">>, AuthProps]),
    {refused, FailErr, FailArgs} = rpc(Config,rabbit_auth_backend_cache, user_login_authorization, [<<"nonguest">>, AuthProps]).

access_response(Config) ->
    AvailableVhost = <<"/">>,
    RestrictedVhost = <<"restricted">>,
    AvailableResource = #resource{virtual_host = AvailableVhost, kind = exchange, name = <<"some">>},
    RestrictedResource = #resource{virtual_host = RestrictedVhost, kind = exchange, name = <<"some">>},
    TopicResource = #resource{virtual_host = AvailableVhost, kind = topic, name = <<"amq.topic">>},
    AuthorisedTopicContext = #{routing_key => <<"a.b">>},
    RestrictedTopicContext = #{routing_key => <<"b.b">>},

    {ok, Auth} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    true = rpc(Config,rabbit_auth_backend_internal, check_vhost_access, [Auth, AvailableVhost, undefined]),
    true = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, AvailableVhost, undefined]),

    false = rpc(Config,rabbit_auth_backend_internal, check_vhost_access, [Auth, RestrictedVhost, undefined]),
    false = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, RestrictedVhost, undefined]),

    true = rpc(Config,rabbit_auth_backend_internal, check_resource_access, [Auth, AvailableResource, configure, #{}]),
    true = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, AvailableResource, configure, #{}]),

    false = rpc(Config,rabbit_auth_backend_internal, check_resource_access, [Auth, RestrictedResource, configure, #{}]),
    false = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, RestrictedResource, configure, #{}]),

    true = rpc(Config,rabbit_auth_backend_internal, check_topic_access, [Auth, TopicResource, write, AuthorisedTopicContext]),
    true = rpc(Config,rabbit_auth_backend_cache, check_topic_access, [Auth, TopicResource, write, AuthorisedTopicContext]),

    false = rpc(Config,rabbit_auth_backend_internal, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]),
    false = rpc(Config,rabbit_auth_backend_cache, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]).

cache_expiration(Config) ->
    AvailableVhost = <<"/">>,
    AvailableResource = #resource{virtual_host = AvailableVhost, kind = excahnge, name = <<"some">>},
    {ok, Auth} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    {ok, Auth} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    true = rpc(Config,rabbit_auth_backend_internal, check_vhost_access, [Auth, AvailableVhost, undefined]),
    true = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, AvailableVhost, undefined]),

    true = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, AvailableResource, configure, #{}]),
    true = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, AvailableResource, configure, #{}]),

    rpc(Config,rabbit_auth_backend_internal, change_password, [<<"guest">>, <<"newpass">>, <<"acting-user">>]),

    {refused, _, _} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    {ok, Auth} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    true = rpc(Config,rabbit_auth_backend_internal, check_vhost_access, [Auth, AvailableVhost, undefined]),
    true = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, AvailableVhost, undefined]),

    true = rpc(Config,rabbit_auth_backend_internal, check_resource_access, [Auth, AvailableResource, configure, #{}]),
    true = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, AvailableResource, configure, #{}]),

    rpc(Config,rabbit_db_user, clear_user_permissions, [<<"guest">>, <<"/">>]),

    false = rpc(Config,rabbit_auth_backend_internal, check_vhost_access, [Auth, AvailableVhost, undefined]),
    true = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, AvailableVhost, undefined]),

    false = rpc(Config,rabbit_auth_backend_internal, check_resource_access, [Auth, AvailableResource, configure, #{}]),
    true = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, AvailableResource, configure, #{}]),

    {ok, TTL} = rpc(Config, application, get_env, [rabbitmq_auth_backend_cache, cache_ttl]),
    timer:sleep(TTL),

    {refused, _, _} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),

    false = rpc(Config,rabbit_auth_backend_internal, check_vhost_access, [Auth, AvailableVhost, undefined]),
    false = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, AvailableVhost, undefined]),

    false = rpc(Config,rabbit_auth_backend_internal, check_resource_access, [Auth, AvailableResource, configure, #{}]),
    false = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, AvailableResource, configure, #{}]).

cache_expiration_topic(Config) ->
    AvailableVhost = <<"/">>,
    TopicResource = #resource{virtual_host = AvailableVhost, kind = topic, name = <<"amq.topic">>},
    RestrictedTopicContext = #{routing_key => <<"b.b">>},

    {ok, Auth} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),

    % topic access is authorised if no permission is found
    true = rpc(Config,rabbit_auth_backend_internal, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]),
    true = rpc(Config,rabbit_auth_backend_cache, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]),

    TopicPermission = {topic_permission,
                       {topic_permission_key,
                        {user_vhost, <<"guest">>, <<"/">>}, <<"amq.topic">>},
                       {permission, undefined, <<"^a">>, <<"^b">>}},
    ok = rpc(Config, rabbit_db_user, set_topic_permissions, [TopicPermission]),

    false = rpc(Config,rabbit_auth_backend_internal, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]),
    true = rpc(Config,rabbit_auth_backend_cache, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]),

    {ok, TTL} = rpc(Config, application, get_env, [rabbitmq_auth_backend_cache, cache_ttl]),
    timer:sleep(TTL),

    false = rpc(Config,rabbit_auth_backend_internal, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]),
    false = rpc(Config,rabbit_auth_backend_cache, check_topic_access, [Auth, TopicResource, write, RestrictedTopicContext]).

cache_hit_across_reconnections(Config) ->
    %% Regression test for issue #16255: the cache backend used to miss on
    %% every reconnection because the underlying socket, which varies per
    %% connection, was part of AuthProps and therefore part of the cache
    %% key. Two sequential AMQP 0-9-1 connections with the same credentials
    %% should result in exactly one call to the underlying authentication
    %% backend.
    ok = rpc(Config, rabbit_auth_backend_cache_counting_mock, reset, []),
    Host = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    Params = #amqp_params_network{host = Host,
                                  port = Port,
                                  username = <<"guest">>,
                                  password = <<"guest">>},
    {ok, Conn1} = amqp_connection:start(Params),
    ok = amqp_connection:close(Conn1),
    {ok, Conn2} = amqp_connection:start(Params),
    ok = amqp_connection:close(Conn2),
    1 = rpc(Config, rabbit_auth_backend_cache_counting_mock,
            authentication_call_count, []).

expiry_timestamp_delegation(Config) ->
    {ok, Auth} = rpc(Config,rabbit_auth_backend_internal, user_login_authentication, [<<"guest">>, [{password, <<"guest">>}]]),
    %% rabbit_auth_backend_internal returns `never` for expiry_timestamp
    never = rpc(Config,rabbit_auth_backend_cache, expiry_timestamp, [Auth]).

cache_entries_do_not_outlive_credentials(Config) ->
    {ok, TTL} = rpc(Config, application, get_env, [rabbitmq_auth_backend_cache, cache_ttl]),
    true = TTL > 3000,
    ExpiryTs = os:system_time(second) + 3,
    AuthProps = [{password, ExpiryTs}],
    Resource = #resource{virtual_host = <<"/">>, kind = exchange, name = <<"some">>},
    Calls = fun() -> rpc(Config, rabbit_auth_backend_cache_expiring_mock, call_count, []) end,

    {ok, Auth} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"user">>, AuthProps]),
    [begin
         {ok, Auth} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"user">>, AuthProps]),
         {ok, _Impl} = rpc(Config,rabbit_auth_backend_cache, user_login_authorization, [<<"user">>, AuthProps]),
         true = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, <<"/">>, undefined]),
         true = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, Resource, read, #{}]),
         true = rpc(Config,rabbit_auth_backend_cache, check_topic_access, [Auth, Resource, read, #{}])
     end || _ <- [1, 2]],
    %% The second round is served from the cache.
    5 = Calls(),

    timer:sleep((ExpiryTs - os:system_time(second)) * 1000 + 100),

    {refused, _, _} = rpc(Config,rabbit_auth_backend_cache, user_login_authentication, [<<"user">>, AuthProps]),
    {refused, _, _} = rpc(Config,rabbit_auth_backend_cache, user_login_authorization, [<<"user">>, AuthProps]),
    false = rpc(Config,rabbit_auth_backend_cache, check_vhost_access, [Auth, <<"/">>, undefined]),
    false = rpc(Config,rabbit_auth_backend_cache, check_resource_access, [Auth, Resource, read, #{}]),
    false = rpc(Config,rabbit_auth_backend_cache, check_topic_access, [Auth, Resource, read, #{}]).

expiry_timestamp_of_different_authn_backend(Config) ->
    Ts = os:system_time(seconds) + 60,
    {ok, User} = rpc(Config, rabbit_access_control, check_user_login,
                     [<<"guest">>, [{password, Ts}],
                      [rabbit_auth_backend_cache]]),
    Ts = rpc(Config, rabbit_access_control, expiry_timestamp, [User]),
    %% Refreshes go to the authn backend, which keeps the expiry.
    {ok, User1} = rpc(Config, rabbit_access_control, update_state, [User, Ts + 60]),
    Ts1 = Ts + 60,
    Ts1 = rpc(Config, rabbit_access_control, expiry_timestamp, [User1]),
    {ok, User2} = rpc(Config, rabbit_access_control, update_state, [User1, Ts + 120]),
    Ts2 = Ts + 120,
    Ts2 = rpc(Config, rabbit_access_control, expiry_timestamp, [User2]),
    {refused, _, _} = rpc(Config, rabbit_access_control, update_state, [User2, refuse]).

unavailable_cached_backend_falls_through(Config) ->
    {error, {cached_backend_not_available, oauth2}} =
        rpc(Config, rabbit_auth_backend_cache, user_login_authentication,
            [<<"guest">>, [{password, <<"guest">>}]]),
    {ok, _} = rpc(Config, rabbit_access_control, check_user_login,
                  [<<"guest">>, [{password, <<"guest">>}],
                   [rabbit_auth_backend_cache, rabbit_auth_backend_internal]]).

rpc(Config, M, F, A) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, M, F, A).
