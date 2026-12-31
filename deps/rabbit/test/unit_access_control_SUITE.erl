% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_access_control_SUITE).

-include_lib("proper/include/proper.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("eunit/include/eunit.hrl").

-compile([export_all, nowarn_export_all]).

all() ->
    [
      {group, sequential_tests},
      {group, parallel_tests},
      {group, default_permissions}
    ].

groups() ->
    [
      {parallel_tests, [parallel], [
          password_hashing,
          put_user_hashing_algorithm,
          version_negotiation,
          tune_ok_with_frame_max_below_minimum,
          tune_ok_with_channel_max_above_maximum,
          expand_topic_permission_prop,
          is_loopback_prop,
          check_user_loopback_prop,
          max_heap_size_unauthenticated
      ]},
      {sequential_tests, [], [
          login_with_credentials_but_no_password,
          login_of_passwordless_user,
          login_of_nonexistent_user,
          set_tags_for_passwordless_user,
          set_tags_atom_creation_gated_by_feature_flag,
          change_password,
          login_with_pbkdf2_sha256_hashed_password,
          login_with_legacy_4_byte_salt_hashed_password,
          auth_backend_internal_expand_topic_permission,
          check_login_as
      ]},
      {default_permissions, [], [
          default_user_gets_configured_permissions
      ]}
    ].

%% -------------------------------------------------------------------
%% Testsuite setup/teardown
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:run_setup_steps(Config).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config).

init_per_group(default_permissions = Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, Group},
        {rmq_nodes_count, 1}
      ]),
    Config2 = rabbit_ct_helpers:merge_app_env(
                Config1,
                {rabbit, [{default_permissions,
                           [<<"^$">>, <<"^wr$">>, <<"^rd$">>]}]}),
    rabbit_ct_helpers:run_steps(Config2,
      rabbit_ct_broker_helpers:setup_steps());
init_per_group(Group, Config) ->
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, Group},
        {rmq_nodes_count, 1}
      ]),
    rabbit_ct_helpers:run_steps(Config1,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

end_per_group(default_permissions, Config) ->
    rabbit_ct_helpers:run_steps(Config,
      rabbit_ct_broker_helpers:teardown_steps());
end_per_group(_Group, Config) ->
    rabbit_ct_helpers:run_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% ---------------------------------------------------------------------------
%% Test Cases
%% ---------------------------------------------------------------------------

password_hashing(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, password_hashing1, [Config]).

password_hashing1(_Config) ->
    rabbit_password_hashing_sha256 = rabbit_password:hashing_mod(),
    application:set_env(rabbit, password_hashing_module,
                        rabbit_password_hashing_md5),
    rabbit_password_hashing_md5    = rabbit_password:hashing_mod(),
    application:set_env(rabbit, password_hashing_module,
                        rabbit_password_hashing_sha256),
    rabbit_password_hashing_sha256 = rabbit_password:hashing_mod(),

    rabbit_password_hashing_sha256 =
        rabbit_password:hashing_mod(rabbit_password_hashing_sha256),
    rabbit_password_hashing_md5    =
        rabbit_password:hashing_mod(rabbit_password_hashing_md5),
    rabbit_password_hashing_md5    =
        rabbit_password:hashing_mod(undefined),

    rabbit_password_hashing_md5    =
        rabbit_auth_backend_internal:hashing_module_for_user(
          internal_user:new()),
    rabbit_password_hashing_md5    =
        rabbit_auth_backend_internal:hashing_module_for_user(
          internal_user:new({hashing_algorithm, undefined})),
    rabbit_password_hashing_md5    =
        rabbit_auth_backend_internal:hashing_module_for_user(
          internal_user:new({hashing_algorithm, rabbit_password_hashing_md5})),

    rabbit_password_hashing_sha256 =
        rabbit_auth_backend_internal:hashing_module_for_user(
          internal_user:new({hashing_algorithm, rabbit_password_hashing_sha256})),

    passed.

put_user_hashing_algorithm(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, put_user_hashing_algorithm1, [Config]).

put_user_hashing_algorithm1(_Config) ->
    ActingUser = <<"put_user_hashing_algorithm_test">>,
    Username = <<"put_user_hashing_algorithm_test_user">>,
    PasswordHash = base64:encode(crypto:strong_rand_bytes(20)),

    %% Every algorithm this node ships must be accepted, on user creation
    %% and on update, and so must a plugin-provided module.
    KnownAlgorithms = [rabbit_password_hashing_md5,
                       rabbit_password_hashing_sha256,
                       rabbit_password_hashing_sha512,
                       rabbit_password_hashing_pbkdf2_sha256,
                       dummy_password_hashing],
    [begin
         User = #{name => Username, password_hash => PasswordHash,
                  hashing_algorithm => atom_to_binary(Alg, utf8),
                  tags => <<"">>},
         _ = rabbit_auth_backend_internal:put_user(User, ActingUser),
         {ok, StoredUser} = rabbit_auth_backend_internal:lookup_user(Username),
         Alg = rabbit_auth_backend_internal:hashing_module_for_user(StoredUser)
     end || Alg <- KnownAlgorithms],

    %% An unrecognised algorithm must be rejected, not turned into a new
    %% atom: atom creation from user input can exhaust the atom table.
    Garbage1 = unique_nonexistent_hashing_module_name(),
    User1 = #{name => Username, password_hash => PasswordHash,
              hashing_algorithm => Garbage1, tags => <<"">>},
    ?assertThrow({error, {unsupported_hashing_algorithm, Garbage1}},
                 rabbit_auth_backend_internal:put_user(User1, ActingUser)),
    ?assertException(error, badarg, binary_to_existing_atom(Garbage1, utf8)),

    Garbage2 = unique_nonexistent_hashing_module_name(),
    User2 = User1#{hashing_algorithm => Garbage2},
    ?assertThrow({error, {unsupported_hashing_algorithm, Garbage2}},
                 rabbit_auth_backend_internal:put_user(User2, ActingUser)),
    ?assertException(error, badarg, binary_to_existing_atom(Garbage2, utf8)),

    %% A module that exists but does not export `hash/1` must be rejected, too.
    User3 = User1#{hashing_algorithm => <<"lists">>},
    ?assertThrow({error, {unsupported_hashing_algorithm, lists}},
                 rabbit_auth_backend_internal:put_user(User3, ActingUser)),

    %% A JSON number or object is neither an atom, a binary nor a list, so
    %% it must be rejected instead of failing with a `function_clause`.
    User4 = User1#{hashing_algorithm => 42},
    ?assertThrow({error, {unsupported_hashing_algorithm, 42}},
                 rabbit_auth_backend_internal:put_user(User4, ActingUser)),
    User5 = User1#{hashing_algorithm => #{}},
    ?assertThrow({error, {unsupported_hashing_algorithm, #{}}},
                 rabbit_auth_backend_internal:put_user(User5, ActingUser)),

    ok = rabbit_auth_backend_internal:delete_user(Username, ActingUser),
    passed.

unique_nonexistent_hashing_module_name() ->
    iolist_to_binary(
      io_lib:format("nonexistent_hashing_module_~b",
                     [erlang:unique_integer([positive])])).

change_password(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, change_password1, [Config]).

change_password1(_Config) ->
    UserName = <<"test_user">>,
    Password = <<"test_password">>,
    case rabbit_auth_backend_internal:lookup_user(UserName) of
        {ok, _} -> rabbit_auth_backend_internal:delete_user(UserName, <<"acting-user">>);
        _       -> ok
    end,
    ok = application:set_env(rabbit, password_hashing_module,
                             rabbit_password_hashing_md5),
    ok = rabbit_auth_backend_internal:add_user(UserName, Password, <<"acting-user">>),
    {ok, #auth_user{username = UserName}} =
        rabbit_auth_backend_internal:user_login_authentication(
            UserName, [{password, Password}]),
    ok = application:set_env(rabbit, password_hashing_module,
                             rabbit_password_hashing_sha256),
    {ok, #auth_user{username = UserName}} =
        rabbit_auth_backend_internal:user_login_authentication(
            UserName, [{password, Password}]),

    NewPassword = <<"test_password1">>,
    ok = rabbit_auth_backend_internal:change_password(UserName, NewPassword,
                                                      <<"acting-user">>),
    {ok, #auth_user{username = UserName}} =
        rabbit_auth_backend_internal:user_login_authentication(
            UserName, [{password, NewPassword}]),

    {refused, _, [UserName]} =
        rabbit_auth_backend_internal:user_login_authentication(
            UserName, [{password, Password}]),
    passed.


login_with_pbkdf2_sha256_hashed_password(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, login_with_pbkdf2_sha256_hashed_password1, [Config]).

login_with_pbkdf2_sha256_hashed_password1(_Config) ->
    UserName = <<"login_with_pbkdf2_sha256_hashed_password-user">>,
    Password = <<"login_with_pbkdf2_sha256_hashed_password-password">>,
    case rabbit_auth_backend_internal:lookup_user(UserName) of
        {ok, _} -> rabbit_auth_backend_internal:delete_user(UserName, <<"acting-user">>);
        _       -> ok
    end,
    PreviousMod = application:get_env(rabbit, password_hashing_module),
    ok = application:set_env(rabbit, password_hashing_module,
                             rabbit_password_hashing_pbkdf2_sha256),
    ok = rabbit_auth_backend_internal:add_user(UserName, Password, <<"acting-user">>),

    {ok, User} = rabbit_auth_backend_internal:lookup_user(UserName),
    ?assertEqual(48, byte_size(internal_user:get_password_hash(User))),

    %% The sentinel salt has to track the configured module's salt width.
    Sentinel = rabbit_auth_backend_internal:dummy_sentinel_user(),
    ?assertEqual(16, byte_size(internal_user:get_password_hash(Sentinel))),
    ?assertNot(rabbit_auth_backend_internal:password_matches(Sentinel, Password)),

    {ok, #auth_user{username = UserName}} =
        rabbit_auth_backend_internal:user_login_authentication(
            UserName, [{password, Password}]),
    {refused, _, [UserName]} =
        rabbit_auth_backend_internal:user_login_authentication(
            UserName, [{password, <<"wrong password">>}]),

    ok = rabbit_auth_backend_internal:delete_user(UserName, <<"acting-user">>),
    ok = case PreviousMod of
             {ok, Mod} -> application:set_env(rabbit, password_hashing_module, Mod);
             undefined -> application:unset_env(rabbit, password_hashing_module)
         end,
    passed.

login_with_legacy_4_byte_salt_hashed_password(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, login_with_legacy_4_byte_salt_hashed_password1, [Config]).

login_with_legacy_4_byte_salt_hashed_password1(_Config) ->
    UserName = <<"login_with_legacy_4_byte_salt_hashed_password-user">>,
    Password = <<"login_with_legacy_4_byte_salt_hashed_password-password">>,
    case rabbit_auth_backend_internal:lookup_user(UserName) of
        {ok, _} -> rabbit_auth_backend_internal:delete_user(UserName, <<"acting-user">>);
        _       -> ok
    end,
    ok = rabbit_auth_backend_internal:add_user(UserName, Password, <<"acting-user">>),
    Hash = rabbit_password:hash(rabbit_password_hashing_sha256, Password),
    ok = rabbit_auth_backend_internal:change_password_hash(
           UserName, Hash, rabbit_password_hashing_sha256),

    {ok, #auth_user{username = UserName}} =
        rabbit_auth_backend_internal:user_login_authentication(
            UserName, [{password, Password}]),

    ok = rabbit_auth_backend_internal:delete_user(UserName, <<"acting-user">>),
    passed.

login_with_credentials_but_no_password(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, login_with_credentials_but_no_password1, [Config]).

login_with_credentials_but_no_password1(_Config) ->
    Username = <<"login_with_credentials_but_no_password-user">>,
    Password = <<"login_with_credentials_but_no_password-password">>,
    ok = rabbit_auth_backend_internal:add_user(Username, Password, <<"acting-user">>),

    ?assertMatch(
       {refused, _Message, [Username]},
        rabbit_auth_backend_internal:user_login_authentication(Username,
                                                              [{key, <<"value">>}])),

    ok = rabbit_auth_backend_internal:delete_user(Username, <<"acting-user">>),

    passed.

%% passwordless users are not supposed to be used with
%% this backend (and PLAIN authentication mechanism in general)
login_of_passwordless_user(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, login_of_passwordless_user1, [Config]).

login_of_passwordless_user1(_Config) ->
    Username = <<"login_of_passwordless_user-user">>,
    Password = <<"">>,
    ok = rabbit_auth_backend_internal:add_user(Username, Password, <<"acting-user">>),

    ?assertMatch(
       {refused, _Message, [Username]},
       rabbit_auth_backend_internal:user_login_authentication(Username,
                                                              [{password, <<"">>}])),

    ?assertMatch(
       {refused, _Format, [Username]},
       rabbit_auth_backend_internal:user_login_authentication(Username,
                                                              [{password, ""}])),

    ok = rabbit_auth_backend_internal:delete_user(Username, <<"acting-user">>),

    passed.

login_of_nonexistent_user(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, login_of_nonexistent_user1, [Config]).

login_of_nonexistent_user1(_Config) ->
    Username = <<"login_of_nonexistent_user-user">>,
    Password = <<"login_of_nonexistent_user-password">>,
    %% Ensure the user does not exist before the test.
    case rabbit_auth_backend_internal:lookup_user(Username) of
        {ok, _} -> rabbit_auth_backend_internal:delete_user(Username, <<"acting-user">>);
        _       -> ok
    end,
    %% Authentication of a non-existent user must return {refused, ...} and
    %% must not crash or return an error tuple.
    ?assertMatch(
       {refused, _Message, [Username]},
       rabbit_auth_backend_internal:user_login_authentication(
           Username, [{password, Password}])),
    passed.


set_tags_for_passwordless_user(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, set_tags_for_passwordless_user1, [Config]).

set_tags_for_passwordless_user1(_Config) ->
    Username = <<"set_tags_for_passwordless_user">>,
    Password = <<"set_tags_for_passwordless_user">>,
    ok = rabbit_auth_backend_internal:add_user(Username, Password,
                                               <<"acting-user">>),
    ok = rabbit_auth_backend_internal:clear_password(Username,
                                                     <<"acting-user">>),
    ok = rabbit_auth_backend_internal:set_tags(Username, [management],
                                               <<"acting-user">>),

    {ok, User1} = rabbit_auth_backend_internal:lookup_user(Username),
    ?assertEqual([<<"management">>], internal_user:get_tags(User1)),

    ok = rabbit_auth_backend_internal:set_tags(Username, [management, policymaker],
                                               <<"acting-user">>),

    {ok, User2} = rabbit_auth_backend_internal:lookup_user(Username),
    ?assertEqual([<<"management">>, <<"policymaker">>], internal_user:get_tags(User2)),

    ok = rabbit_auth_backend_internal:set_tags(Username, [],
                                               <<"acting-user">>),

    {ok, User3} = rabbit_auth_backend_internal:lookup_user(Username),
    ?assertEqual([], internal_user:get_tags(User3)),

    ok = rabbit_auth_backend_internal:delete_user(Username,
                                                  <<"acting-user">>),

    passed.

set_tags_atom_creation_gated_by_feature_flag(Config) ->
    passed = rabbit_ct_broker_helpers:rpc(Config, 0,
      ?MODULE, set_tags_atom_creation_gated_by_feature_flag1, []).

set_tags_atom_creation_gated_by_feature_flag1() ->
    Username = <<"set_tags_atom_creation_gated_by_feature_flag">>,
    ok = rabbit_auth_backend_internal:add_user(Username, <<"hunter2-1234567890">>,
                                               <<"acting-user">>),
    ok = meck:new(rabbit_feature_flags, [passthrough, no_link]),
    try
        ok = meck:expect(rabbit_feature_flags, is_enabled,
                         fun('rabbitmq_4.4.0') -> false;
                            (Other) -> meck:passthrough([Other])
                         end),
        LegacyTag = unique_tag(),
        ok = rabbit_auth_backend_internal:set_tags(Username, [LegacyTag],
                                                   <<"acting-user">>),
        %% While the flag is disabled, tags are still atomized for
        %% compatibility with nodes that predate the binary switch.
        ?assert(is_atom(binary_to_existing_atom(LegacyTag, utf8))),

        %% `internal_user:get_tags/1` still normalizes that legacy atom
        %% to a binary on read.
        {ok, LegacyUser} = rabbit_auth_backend_internal:lookup_user(Username),
        ?assertEqual([LegacyTag], internal_user:get_tags(LegacyUser)),

        ok = meck:expect(rabbit_feature_flags, is_enabled,
                         fun('rabbitmq_4.4.0') -> true;
                            (Other) -> meck:passthrough([Other])
                         end),
        NewTag = unique_tag(),
        ok = rabbit_auth_backend_internal:set_tags(Username, [NewTag],
                                                   <<"acting-user">>),
        %% Once the flag is enabled, a never-before-seen tag must not
        %% become an atom, regardless of how many distinct tags an
        %% administrator sets.
        ?assertException(error, badarg, binary_to_existing_atom(NewTag, utf8)),

        {ok, User} = rabbit_auth_backend_internal:lookup_user(Username),
        ?assertEqual([NewTag], internal_user:get_tags(User))
    after
        meck:unload(rabbit_feature_flags),
        rabbit_auth_backend_internal:delete_user(Username, <<"acting-user">>)
    end,
    passed.

unique_tag() ->
    list_to_binary("unit_access_control_tag_" ++
                    integer_to_list(erlang:unique_integer([positive]))).

auth_backend_internal_expand_topic_permission(_Config) ->
    ExpandMap = #{<<"username">> => <<"guest">>, <<"vhost">> => <<"default">>},
    %% simple case
    <<"services/default/accounts/guest/notifications">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"services/{vhost}/accounts/{username}/notifications">>,
            ExpandMap
        ),
    %% replace variable twice
    <<"services/default/accounts/default/guest/notifications">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"services/{vhost}/accounts/{vhost}/{username}/notifications">>,
            ExpandMap
        ),
    %% nothing to replace
    <<"services/accounts/notifications">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"services/accounts/notifications">>,
            ExpandMap
        ),
    %% the expand map isn't defined
    <<"services/{vhost}/accounts/{username}/notifications">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"services/{vhost}/accounts/{username}/notifications">>,
            undefined
        ),
    %% the expand map is empty
    <<"services/{vhost}/accounts/{username}/notifications">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"services/{vhost}/accounts/{username}/notifications">>,
            #{}
        ),

    %% value with special characters
    <<"^\\.\\*-sensors$">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"^{client_id}-sensors$">>,
            #{<<"client_id">> => <<".*">>}
        ),
    %% value with all special characters
    <<"^\\\\\\^\\$\\.\\|\\?\\*\\+\\(\\)\\[\\]\\{\\}$">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"^{client_id}$">>,
            #{<<"client_id">> => <<"\\^$.|?*+()[]{}">>}
        ),
    %% expanded pattern matches the value literally
    Pattern = rabbit_auth_backend_internal:expand_topic_permission(
        <<"^{client_id}-sensors$">>,
        #{<<"client_id">> => <<".*">>}
    ),
    nomatch = re:run(<<"anything-sensors">>, Pattern, [{capture, none}]),
    match = re:run(<<".*-sensors">>, Pattern, [{capture, none}]),
    %% value with brackets and pipe
    PatternPipe = rabbit_auth_backend_internal:expand_topic_permission(
        <<"^{client_id}$">>,
        #{<<"client_id">> => <<"a]|[b">>}
    ),
    nomatch = re:run(<<"a">>, PatternPipe, [{capture, none}]),
    nomatch = re:run(<<"b">>, PatternPipe, [{capture, none}]),
    match = re:run(<<"a]|[b">>, PatternPipe, [{capture, none}]),
    %% plain value
    <<"^device123-sensors$">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"^{client_id}-sensors$">>,
            #{<<"client_id">> => <<"device123">>}
        ),
    %% multiple variables
    Result = rabbit_auth_backend_internal:expand_topic_permission(
        <<"^{username}.{client_id}$">>,
        #{<<"username">> => <<"user.name">>, <<"client_id">> => <<"id*1">>}
    ),
    match = re:run(<<"user.name.id*1">>, Result, [{capture, none}]),
    nomatch = re:run(<<"userXname.idZ1">>, Result, [{capture, none}]),
    %% empty value
    <<"^-sensors$">> =
        rabbit_auth_backend_internal:expand_topic_permission(
            <<"^{client_id}-sensors$">>,
            #{<<"client_id">> => <<>>}
        ),
    ok.

expand_topic_permission_prop(_Config) ->
    Property = fun () -> prop_expand_topic_permission_matches_literally() end,
    rabbit_ct_proper_helpers:run_proper(Property, [], 1000).

prop_expand_topic_permission_matches_literally() ->
    ?FORALL(V, binary(),
        begin
            Pattern = rabbit_auth_backend_internal:expand_topic_permission(
                <<"^{x}$">>, #{<<"x">> => V}),
            case re:run(V, Pattern, [{capture, none}]) of
                match -> true;
                nomatch -> false
            end
        end).

is_loopback_prop(_Config) ->
    Property = fun () -> prop_is_loopback() end,
    rabbit_ct_proper_helpers:run_proper(Property, [], 1000).

prop_is_loopback() ->
    ?FORALL(Addr, ip_address(),
        begin
            Result = rabbit_net:is_loopback(Addr),
            Expected = expected_is_loopback(Addr),
            Result =:= Expected
        end).

check_user_loopback_prop(Config) ->
    Property = fun () -> prop_check_user_loopback(Config) end,
    rabbit_ct_proper_helpers:run_proper(Property, [], 1000).

prop_check_user_loopback(Config) ->
    ?FORALL({Addr, IsLoopbackUser}, {ip_address(), boolean()},
        begin
            Username = <<"test_user">>,
            LoopbackUsers = case IsLoopbackUser of
                                true  -> [Username];
                                false -> []
                            end,
            rabbit_ct_broker_helpers:rpc(Config, 0,
                application, set_env, [rabbit, loopback_users, LoopbackUsers]),
            Result = rabbit_ct_broker_helpers:rpc(Config, 0,
                rabbit_access_control, check_user_loopback, [Username, Addr]),
            IsLoopback = expected_is_loopback(Addr),
            Expected = case IsLoopback orelse not IsLoopbackUser of
                           true  -> ok;
                           false -> not_allowed
                       end,
            Result =:= Expected
        end).

%% Biased toward an even split between loopback and non-loopback addresses.
ip_address() ->
    proper_types:frequency([
        {3, ipv4_loopback()},
        {3, ipv4_non_loopback()},
        {1, ipv6_loopback()},
        {2, ipv6_non_loopback()},
        {2, ipv4_mapped_ipv6_loopback()},
        {2, ipv4_mapped_ipv6_non_loopback()}
    ]).

ipv4_loopback() ->
    ?LET({B, C, D},
         {proper_types:range(0, 255),
          proper_types:range(0, 255),
          proper_types:range(0, 255)},
         {127, B, C, D}).

ipv4_non_loopback() ->
    ?SUCHTHAT(Addr,
              ?LET({A, B, C, D},
                   {proper_types:range(0, 255),
                    proper_types:range(0, 255),
                    proper_types:range(0, 255),
                    proper_types:range(0, 255)},
                   {A, B, C, D}),
              element(1, Addr) =/= 127).

ipv6_loopback() ->
    proper_types:exactly({0, 0, 0, 0, 0, 0, 0, 1}).

ipv6_non_loopback() ->
    ?SUCHTHAT(Addr,
              ?LET({A, B, C, D, E, F, G, H},
                   {proper_types:range(0, 65535),
                    proper_types:range(0, 65535),
                    proper_types:range(0, 65535),
                    proper_types:range(0, 65535),
                    proper_types:range(0, 65535),
                    proper_types:range(0, 65535),
                    proper_types:range(0, 65535),
                    proper_types:range(0, 65535)},
                   {A, B, C, D, E, F, G, H}),
              Addr =/= {0, 0, 0, 0, 0, 0, 0, 1} andalso
              element(6, Addr) =/= 65535).

ipv4_mapped_ipv6_loopback() ->
    ?LET({B, C, D},
         {proper_types:range(0, 255),
          proper_types:range(0, 255),
          proper_types:range(0, 255)},
         {0, 0, 0, 0, 0, 65535, 127 * 256 + B, C * 256 + D}).

ipv4_mapped_ipv6_non_loopback() ->
    ?SUCHTHAT(Addr,
              ?LET({A, B, C, D},
                   {proper_types:range(0, 255),
                    proper_types:range(0, 255),
                    proper_types:range(0, 255),
                    proper_types:range(0, 255)},
                   {0, 0, 0, 0, 0, 65535, A * 256 + B, C * 256 + D}),
              element(7, Addr) bsr 8 =/= 127).

expected_is_loopback({127, _, _, _})             -> true;
expected_is_loopback({0, 0, 0, 0, 0, 0, 0, 1})  -> true;
expected_is_loopback({0, 0, 0, 0, 0, 65535, AB, CD}) ->
    expected_is_loopback({AB bsr 8, AB band 255, CD bsr 8, CD band 255});
expected_is_loopback(_)                          -> false.

%% Test AMQP 1.0 §2.2
max_heap_size_unauthenticated(_Config) ->
    {Pid, Ref} = spawn_monitor(
                   fun() ->
                           ok = rabbit_access_control:set_max_heap_size_unauthenticated(rabbit),
                           Bins = [binary:copy(<<0>>, 1024 * 1024) || _ <- lists:seq(1, 32)],
                           erlang:garbage_collect(),
                           exit({survived, length(Bins)})
                   end),
    receive
        {'DOWN', Ref, process, Pid, Reason} ->
            ?assertEqual(killed, Reason)
    end.

version_negotiation(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, ?MODULE, version_negotiation1, [Config]).

version_negotiation1(Config) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),

    [?assertEqual(<<"AMQP",3,1,0,0>>,
                  version_negotiation2(Hostname, Port, Vsn)) ||
     Vsn <- [<<"AMQP",0,1,0,0>>,
             <<"AMQP",0,1,0,1>>,
             <<"AMQP",0,1,1,0>>,
             <<"AMQP",0,9,1,0>>,
             <<"AMQP",0,0,8,0>>,
             <<"AMQP",1,1,0,0>>,
             <<"AMQP",2,1,0,0>>,
             <<"AMQP",3,1,0,0>>,
             <<"AMQP",3,1,0,1>>,
             <<"AMQP",3,1,0,1>>,
             <<"AMQP",4,1,0,0>>,
             <<"AMQP",9,1,0,0>>,
             <<"XXXX",0,1,0,0>>,
             <<"XXXX",0,0,9,1>>
            ]],

    [?assertEqual(<<"AMQP",0,0,9,1>>,
                  version_negotiation2(Hostname, Port, Vsn)) ||
     Vsn <- [<<"AMQP",0,0,9,2>>,
             <<"AMQP",0,0,10,0>>,
             <<"AMQP",0,0,10,1>>]],
    ok.

version_negotiation2(Hostname, Port, Header) ->
    {ok, C} = gen_tcp:connect(Hostname, Port, [binary, {active, false}]),
    ok = gen_tcp:send(C, Header),
    {ok, ServerVersion} = gen_tcp:recv(C, 8, 100),
    ok = gen_tcp:close(C),
    ServerVersion.

tune_ok_with_frame_max_below_minimum(Config) ->
    ?assertMatch(
       #'connection.close'{reply_code = 530,
                           reply_text = <<"NOT_ALLOWED - negotiated frame_max = 4096 ",
                                          _/binary>>},
       tune_ok_reply(Config, fun(Tune) -> Tune#'connection.tune_ok'{frame_max = 4096} end)).

tune_ok_with_channel_max_above_maximum(Config) ->
    Max = rabbit_ct_broker_helpers:rpc(Config, 0, application, get_env, [rabbit, channel_max]),
    {ok, ServerMax} = Max,
    ?assert(ServerMax > 0),
    ?assertMatch(
       #'connection.close'{reply_code = 530,
                           reply_text = <<"NOT_ALLOWED - negotiated channel_max = ",
                                          _/binary>>},
       tune_ok_reply(Config, fun(Tune) -> Tune#'connection.tune_ok'{channel_max = ServerMax + 1} end)).

%% Returns the method the node sends in response to a `connection.tune_ok`
%% produced by `Modify` from the values in `connection.tune`.
tune_ok_reply(Config, Modify) ->
    Hostname = ?config(rmq_hostname, Config),
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_amqp),
    {ok, Sock} = gen_tcp:connect(Hostname, Port, [binary, {active, false}]),
    ok = gen_tcp:send(Sock, <<"AMQP",0,0,9,1>>),
    #'connection.start'{} = read_channel0_method(Sock),
    ok = write_channel0_method(
           Sock, #'connection.start_ok'{client_properties = [],
                                        mechanism = <<"PLAIN">>,
                                        response = <<0,"guest",0,"guest">>,
                                        locale = <<"en_US">>}),
    #'connection.tune'{channel_max = ChannelMax,
                       frame_max = FrameMax} = read_channel0_method(Sock),
    TuneOk = #'connection.tune_ok'{channel_max = ChannelMax,
                                   frame_max = FrameMax,
                                   heartbeat = 0},
    ok = write_channel0_method(Sock, Modify(TuneOk)),
    Reply = read_channel0_method(Sock),
    ok = gen_tcp:close(Sock),
    Reply.

write_channel0_method(Sock, Method) ->
    gen_tcp:send(Sock, rabbit_binary_generator:build_simple_method_frame(0, Method)).

read_channel0_method(Sock) ->
    %% Shorter than the delay before a silent close
    {ok, <<1, 0:16, Size:32>>} = gen_tcp:recv(Sock, 7, 1000),
    {ok, <<Payload:Size/binary, ?FRAME_END>>} = gen_tcp:recv(Sock, Size + 1, 1000),
    {method, Name, Fields} = rabbit_command_assembler:analyze_frame(1, Payload),
    rabbit_framing_amqp_0_9_1:decode_method_fields(Name, Fields).

check_login_as(Config) ->
    Check = fun(ActingUser, Username, PasswordChecked) ->
                    rabbit_ct_broker_helpers:rpc(
                      Config, 0, rabbit_access_control, check_login_as,
                      [ActingUser, Username, PasswordChecked])
            end,
    User = fun(Tags) -> #user{username = <<"pm">>, tags = Tags, authz_backends = []} end,
    ok = Check(none, none, false),
    [ok = Check(User(Tags), none, false)
     || Tags <- [[administrator], [<<"administrator">>]]],
    ok = Check(User([<<"policymaker">>]), <<"pm">>, true),
    ok = Check(User([<<"policymaker">>]), <<"other">>, true),
    [{error, _, _} = Check(User(Tags), Username, PasswordChecked)
     || Tags <- [[policymaker], [<<"policymaker">>]],
        {Username, PasswordChecked} <- [{none, true}, {<<"pm">>, false},
                                        {<<"other">>, false},
                                        {<<"guest">>, true}]],
    ok = Check(User([<<"administrator">>]), <<"guest">>, true),
    ok = Check(#user{username = <<"guest">>, tags = [], authz_backends = []},
               <<"guest">>, true),
    ok.

default_user_gets_configured_permissions(Config) ->
    [Perms] = rabbit_ct_broker_helpers:rpc(
                Config, 0, rabbit_auth_backend_internal,
                list_user_permissions, [<<"guest">>]),
    ?assertEqual(<<"^$">>, proplists:get_value(configure, Perms)),
    ?assertEqual(<<"^wr$">>, proplists:get_value(write, Perms)),
    ?assertEqual(<<"^rd$">>, proplists:get_value(read, Perms)).
