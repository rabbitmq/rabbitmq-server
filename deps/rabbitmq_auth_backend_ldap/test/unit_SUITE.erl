%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("rabbitmq_auth_backend_ldap/include/logging.hrl").
-include_lib("eldap/include/eldap.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").

-compile([export_all]).

%% As in rabbit_auth_backend_ldap
-record(impl, { user_dn, password }).

all() ->
    [
     fill,
     ad_fill,
     fill_does_not_expand_substituted_values,
     fill_re,
     match_query_variables_in_regular_expression,
     attribute_query_scope,
     attribute_name_case,
     query_evaluation_with_search_errors,
     dn_lookup_result_handling,
     passwordless_login_dn_lookup,
     dn_lookup_compares_attribute_value,
     dn_lookup_fallback_search_failures,
     dn_lookup_fallback_search_base,
     ad_name_forms_dn_lookup_prebind,
     ad_name_forms_dn_lookup_postbind,
     prebind_lookup_failure_does_not_bind_as_user,
     passwordless_login_lookup_failures_and_tags,
     nested_group_search_with_several_parents,
     query_operators_propagate_search_errors,
     for_query_resolution,
     aborted_match_is_an_error,
     authorisation_callbacks_deny_on_search_errors,
     topic_read_query_variables_with_wildcard_word,
     rfc4514_escape_value,
     rfc4514_fill_dn,
     dn_lookup_fallback_dn_escaping,
     user_dn_pattern_escaping_rmq_4282,
     user_bind_pattern_escaping_rmq_4282,
     leading_special_char_no_dn_injection_rmq_4282,
     authz_query_dn_pattern_escaping_rmq_4282,
     ad_variable_pattern_escaping_rmq_4282,
     bare_username_pattern_gh_17271,
     non_dn_pattern_no_escaping,
     invalid_credentials_refused_is_not_a_format_string,
     invalid_credentials_via_with_login_is_not_a_format_string,
     connection_is_purged_after_failed_operation,
     anon_connection_is_purged_after_failed_operation,
     connection_is_purged_after_unexpected_bind_response,
     one_off_connection_is_replaced_after_failed_operation,
     connection_is_closed_after_failed_starttls,
     connection_error_inside_a_query_is_retried_on_a_new_connection,
     repeated_connection_errors_exhaust_retries,
     connection_error_in_second_operand_is_retried_on_a_new_connection,
     connection_error_in_nested_group_search_is_retried_on_a_new_connection,
     tag_queries_are_retried_on_a_new_connection,
     user_dn_pattern_gh_7161,
     missing_password_is_not_a_passwordless_login,
     format_different_types_of_ldap_attribute_values,
     ldap_log_domain_routing,
     ldap_log_callsites_carry_domain
    ].

fill(_Config) ->
    F = fun(Fmt, Args, Res) ->
                ?assertEqual(Res, rabbit_auth_backend_ldap_util:fill(Fmt, Args))
        end,
    F("x${username}x", [{username,  "ab"}],     "xabx"),
    F("x${username}x", [{username,  ab}],       "xabx"),
    F("x${username}x", [{username,  <<"ab">>}], "xabx"),
    F("x${username}x", [{username,  ""}],       "xx"),
    F("x${username}x", [{fusername, "ab"}],     "x${username}x"),
    F("x${usernamex",  [{username,  "ab"}],     "x${usernamex"),
    F("x${username}x", [{username,  "a\\b"}],   "xa\\bx"),
    F("x${username}x", [{username,  "a&b"}],    "xa&bx"),
    F("${ns.key}-${Client_ID}-${v2}",
      [{'ns.key', "a"}, {'Client_ID', "b"}, {v2, "c"}], "a-b-c"),
    F("${ns.key}", [{username, "a"}], "${ns.key}"),
    ok.

fill_does_not_expand_substituted_values(_Config) ->
    Name = "${ad_domain}${ad_user}${username}",
    ?assertEqual("cn=" ++ Name,
                 rabbit_auth_backend_ldap_util:fill(
                   "cn=${username}", [{username, Name}])),
    ?assertEqual("cn=" ++ Name ++ ",d=" ++ "x" ++ ",u=" ++ "y",
                 rabbit_auth_backend_ldap_util:fill(
                   "cn=${username},d=${ad_domain},u=${ad_user}",
                   [{username, Name}, {ad_domain, "x"}, {ad_user, "y"}])),
    ?assertEqual("cn=" ++ Name,
                 rabbit_ldap_rfc4514:fill_dn(
                   "cn=${username}", [{username, Name}])),
    DownLevel = <<"${ad_domain}\\${ad_user}${username}">>,
    ADArgs = rabbit_auth_backend_ldap_util:get_active_directory_args(DownLevel),
    Filled = rabbit_auth_backend_ldap_util:fill(
               "${username}", [{username, DownLevel} | ADArgs]),
    ?assertEqual(binary_to_list(DownLevel), Filled),
    Big = lists:flatten(lists:duplicate(2000, "${ad_domain}${ad_user}")),
    BigFilled = rabbit_auth_backend_ldap_util:fill(
                  "${username}", [{username, Big}, {ad_domain, Big}, {ad_user, Big}]),
    ?assertEqual(length(Big), length(BigFilled)),
    ok.

fill_re(_Config) ->
    F = fun(Fmt, Args, Res) ->
                ?assertEqual(Res, rabbit_auth_backend_ldap_util:fill_re(Fmt, Args))
        end,
    F("^${username}-", [{username, "bob"}],         "^bob-"),
    F("^${username}-", [{username, <<"x|.*$|">>}],  "^x\\|\\.\\*\\$\\|-"),
    F("^${username}-", [{username, "a.b"}],         "^a\\.b-"),
    F("^${username}-", [{username, <<"CORP\\a">>}], "^CORP\\\\a-"),
    F("^${ad_domain}-${ad_user}$",
      rabbit_auth_backend_ldap_util:get_active_directory_args(<<"C.D\\a+b">>),
      "^C\\.D-a\\+b$"),
    F("^${resource}$", [{resource, queue}],          "^queue$"),
    F("[${name}]",     [{name, <<"a-z">>}],          "[a\\-z]"),
    F("^${name}$",     [{name, <<"ü.ö"/utf8>>}],
      binary_to_list(<<"^ü\\.ö$"/utf8>>)),
    F("^${user_dn}$",  [{user_dn, "cn=a\\,b+c"}],   "^cn=a\\\\,b\\+c$"),
    F("^${username}$", [{username, "${name}"}, {name, "x"}], "^\\$\\{name\\}$"),
    F("x${ip}x",       [{ip, {127,0,0,1}}],          "xx"),
    F(<<"^${username}-">>, [{username, <<"a.b">>}],    "^a\\.b-"),
    F("^${username}-", [{username, "a"}, {other, [{x, 1}]}], "^a-"),
    ok.

match_query_variables_in_regular_expression(_Config) ->
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    M = fun(Query, Args) ->
                rabbit_auth_backend_ldap:evaluate(Query, Args, undefined, undefined)
        end,
    Queries = [{match, {string, "${name}"}, {string, "^${username}-"}},
               {match, "${name}", {string, "^${username}-"}},
               {match, {string, "${name}"}, "^${username}-"},
               {match, "${name}", "^${username}-"},
               {match, {for, [{resource, queue, {string, "${name}"}}]},
                {string, "^${username}-"}},
               {match, {string, "${name}"}, {string, <<"^${username}-">>}},
               {match, {string, "${name}"},
                {for, [{resource, queue, {string, "^${username}-"}}]}}],
    Args = fun(Username, Name) ->
                   [{username, Username}, {resource, queue}, {name, Name}]
           end,
    try
        [begin
             ?assert(M(Q, Args(<<"bob">>, <<"bob-q">>))),
             ?assertNot(M(Q, Args(<<"bob">>, <<"alice-q">>))),
             ?assertNot(M(Q, Args(<<"x|.*$|">>, <<"alice-q">>))),
             ?assert(M(Q, Args(<<"x|.*$|">>, <<"x|.*$|-q">>))),
             ?assertNot(M(Q, Args(<<"a.b">>, <<"axb-q">>))),
             ?assert(M(Q, Args(<<"CORP\\alice">>, <<"CORP\\alice-q">>))),
             ?assertNot(M(Q, Args(<<"CORP\\walter">>, <<"CORPxalter-q">>))),
             ?assert(M(Q, Args(<<"john.smith@corp.example.com">>,
                               <<"john.smith@corp.example.com-q">>))),
             ?assertNot(M(Q, Args(<<"john.smith">>, <<"john_smith-q">>))),
             ?assert(M(Q, Args(<<"svc-rabbit$">>, <<"svc-rabbit$-q">>))),
             ?assert(M(Q, Args(<<"j+o(b)">>, <<"j+o(b)-q">>)))
         end || Q <- Queries],
        ?assert(M({match, {string, "${name}"}, {string, "^a\\.b$"}},
                  Args(<<"bob">>, <<"a.b">>))),
        Topic = {match, {string, "${routing_key}"},
                 {string, "^devices\\.${variable_map.client_id}\\."}},
        TopicArgs = fun(ClientId) ->
                            [{username, <<"bob">>},
                             {routing_key, <<"devices.d1.cmd">>},
                             {'variable_map.client_id', ClientId}]
                    end,
        ?assert(M(Topic, TopicArgs(<<"d1">>))),
        ?assertNot(M(Topic, TopicArgs(<<"x|.*">>)))
    after
        restore_env(log, PrevLog)
    end.

rfc4514_escape_value(_Config) ->
    E = fun(V, Res) ->
                ?assertEqual(Res, rabbit_ldap_rfc4514:escape_value(V))
        end,
    %% No escaping needed
    E("simple", "simple"),
    E("", ""),
    E(<<"binary">>, <<"binary">>),
    E(atom, "atom"),
    %% Comma escaping
    E("user,ou=Evil", "user\\,ou=Evil"),
    %% All special characters
    E("a+b", "a\\+b"),
    E("a\"b", "a\\\"b"),
    E("a\\b", "a\\\\b"),
    E("a<b", "a\\<b"),
    E("a>b", "a\\>b"),
    E("a;b", "a\\;b"),
    %% Leading space and hash
    E(" leading", "\\ leading"),
    E("#leading", "\\#leading"),
    %% Trailing space
    E("trailing ", "trailing\\ "),
    %% Leading AND trailing space
    E(" both ", "\\ both\\ "),
    %% Middle space is not escaped
    E("a b", "a b"),
    %% Multiple specials
    E("a,b+c", "a\\,b\\+c"),
    %% Backslash followed by comma
    E("a\\,b", "a\\\\\\,b"),
    %% NUL byte
    E([0], [$\\, 0]),
    %% Single special characters
    E(",", "\\,"),
    E("\\", "\\\\"),
    %% Non-string passthrough
    E(42, 42),
    E({1,2,3}, {1,2,3}),
    ok.

rfc4514_fill_dn(_Config) ->
    F = fun(Fmt, Args, Res) ->
                ?assertEqual(Res, rabbit_ldap_rfc4514:fill_dn(Fmt, Args))
        end,
    %% A comma in the substituted value is escaped
    F("cn=${username},ou=People", [{username, "user,ou=Evil"}],
      "cn=user\\,ou=Evil,ou=People"),
    %% user_dn is NOT escaped (it is already a complete DN)
    F("${user_dn}", [{user_dn, "cn=John,ou=People,dc=example"}],
      "cn=John,ou=People,dc=example"),
    %% Mixed: user_dn passed through, username escaped
    F("${user_dn}", [{user_dn, "cn=a,dc=b"}, {username, "x,y"}],
      "cn=a,dc=b"),
    F("cn=${username},dc=b", [{user_dn, "cn=a,dc=b"}, {username, "x,y"}],
      "cn=x\\,y,dc=b"),
    ok.

dn_lookup_fallback_dn_escaping(_Config) ->
    PrevPattern = application:get_env(rabbitmq_auth_backend_ldap, user_dn_pattern),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    ok = application:set_env(rabbitmq_auth_backend_ldap, user_dn_pattern,
                             "cn=${username},ou=People,dc=example,dc=com"),
    try
        %% No DN-special characters: escaping is a no-op
        ?assertEqual(rabbit_auth_backend_ldap:fill_user_dn_pattern("alice"),
                     rabbit_auth_backend_ldap:escaped_user_dn("alice")),
        ?assertEqual("cn=alice,ou=People,dc=example,dc=com",
                     rabbit_auth_backend_ldap:escaped_user_dn("alice")),
        %% A comma in the substituted value is escaped
        ?assertEqual("cn=evil\\,ou=admins,ou=People,dc=example,dc=com",
                     rabbit_auth_backend_ldap:escaped_user_dn("evil,ou=admins")),
        %% A binary username (the form used at runtime) is handled identically
        ?assertEqual("cn=evil\\,ou=admins,ou=People,dc=example,dc=com",
                     rabbit_auth_backend_ldap:escaped_user_dn(<<"evil,ou=admins">>)),
        %% Bare fill leaves the substituted value unescaped
        ?assertEqual("cn=evil,ou=admins,ou=People,dc=example,dc=com",
                     rabbit_auth_backend_ldap:fill_user_dn_pattern("evil,ou=admins"))
    after
        restore_env(user_dn_pattern, PrevPattern),
        restore_env(log, PrevLog)
    end,
    ok.

%% A `user_dn_pattern' with an `attr=value' pair is a DN template: a value
%% substituted into it is escaped whole, backslashes included (see
%% rabbitmq/rabbitmq-server#17271, RMQ-4282).
%%
%% A pattern without `attr=value' is not a DN template, so its substituted
%% values are not escaped; see non_dn_pattern_no_escaping for that case.
%%
%% Real logins supply binary usernames (only binaries are split into AD
%% args), so these tests use binaries throughout.
user_dn_pattern_escaping_rmq_4282(_Config) ->
    PrevPattern = application:get_env(rabbitmq_auth_backend_ldap, user_dn_pattern),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    ok = application:set_env(rabbitmq_auth_backend_ldap, user_dn_pattern,
                             "cn=${username},ou=People,dc=example,dc=com"),
    Suffix = ",ou=People,dc=example,dc=com",
    try
        %% Raw fill (filter values, e.g. dn_lookup) is unescaped.
        ?assertEqual("cn=foo\\bar" ++ Suffix,
                     rabbit_auth_backend_ldap:fill_user_dn_pattern(<<"foo\\bar">>)),
        ?assertEqual("cn=foo\\\\bar" ++ Suffix,
                     rabbit_auth_backend_ldap:escaped_user_dn(<<"foo\\bar">>)),
        ?assertEqual("cn=foo\\\\evil\\,ou=admins" ++ Suffix,
                     rabbit_auth_backend_ldap:escaped_user_dn(
                       <<"foo\\evil,ou=admins">>)),
        [?assertEqual("cn=" ++
                          rabbit_ldap_rfc4514:escape_value(binary_to_list(U)) ++
                          Suffix,
                      rabbit_auth_backend_ldap:escaped_user_dn(U))
         || U <- [<<"A\\B\\C">>, <<"\\user">>, <<"DOMAIN\\">>,
                  <<"foo@example.test">>, <<"alice">>, <<" alice">>,
                  <<"#alice">>, <<"alice ">>, <<>>, <<"жозефина"/utf8>>]]
    after
        restore_env(user_dn_pattern, PrevPattern),
        restore_env(log, PrevLog)
    end,
    ok.

%% A bind pattern without an `attr=value' pair does not produce a DN, so its
%% substituted values are not escaped.
non_dn_pattern_no_escaping(_Config) ->
    PrevPattern = application:get_env(rabbitmq_auth_backend_ldap, user_dn_pattern),
    PrevBindPattern = application:get_env(rabbitmq_auth_backend_ldap, user_bind_pattern),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    try
        ok = application:set_env(rabbitmq_auth_backend_ldap, user_dn_pattern,
                                 "${username}@example.com"),
        ?assertEqual("O'Brien,Sean@example.com",
                     rabbit_auth_backend_ldap:escaped_user_dn(<<"O'Brien,Sean">>)),
        ok = application:set_env(rabbitmq_auth_backend_ldap, user_bind_pattern,
                                 "${ad_user}@${ad_domain}.example"),
        ?assertEqual("a,b@CORP.example",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(<<"CORP\\a,b">>)),
        ok = application:set_env(rabbitmq_auth_backend_ldap, user_bind_pattern,
                                 "EXAMPLE\\${username}"),
        ?assertEqual("EXAMPLE\\a+b",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(<<"a+b">>))
    after
        restore_env(user_dn_pattern, PrevPattern),
        restore_env(user_bind_pattern, PrevBindPattern),
        restore_env(log, PrevLog)
    end,
    ok.

%% GH-17271: with the default `${username}' pattern the username is the whole
%% bind name, so escaping it as an attribute value corrupted client-supplied
%% DNs: every RDN separator gained a backslash and the bind was refused.
bare_username_pattern_gh_17271(_Config) ->
    PrevPattern = application:get_env(rabbitmq_auth_backend_ldap, user_dn_pattern),
    PrevBindPattern = application:get_env(rabbitmq_auth_backend_ldap, user_bind_pattern),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    ok = application:set_env(rabbitmq_auth_backend_ldap, user_dn_pattern, "${username}"),
    ok = application:set_env(rabbitmq_auth_backend_ldap, user_bind_pattern, none),
    %% A DN whose first RDN value carries an escaped comma, as the client sends it.
    DN = "CN=Lim\\, John,OU=PD,OU=Users,DC=example,DC=com",
    try
        ?assertEqual(DN, rabbit_auth_backend_ldap:escaped_user_dn(
                           list_to_binary(DN))),
        %% With no `user_bind_pattern', the simple bind falls back to
        %% `user_dn_pattern'.
        ?assertEqual(DN, rabbit_auth_backend_ldap:simple_bind_fill_pattern(
                           list_to_binary(DN))),
        %% Other whole bind names are passed through as typed.
        [?assertEqual(N, rabbit_auth_backend_ldap:escaped_user_dn(
                           list_to_binary(N)))
         || N <- ["alice", "alice@example.com", "CORP\\alice",
                  "CN=Smith\\+Jones,DC=example", ""]],
        ?assertEqual(binary_to_list(<<"жозефина"/utf8>>),
                     rabbit_auth_backend_ldap:escaped_user_dn(<<"жозефина"/utf8>>))
    after
        restore_env(user_dn_pattern, PrevPattern),
        restore_env(user_bind_pattern, PrevBindPattern),
        restore_env(log, PrevLog)
    end,
    ok.

%% The same rules apply to `user_bind_pattern', not just `user_dn_pattern'.
user_bind_pattern_escaping_rmq_4282(_Config) ->
    PrevBindPattern = application:get_env(rabbitmq_auth_backend_ldap, user_bind_pattern),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    ok = application:set_env(rabbitmq_auth_backend_ldap, user_bind_pattern,
                             "cn=${username},ou=People"),
    try
        ?assertEqual("cn=foo\\\\bar,ou=People",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(
                       <<"foo\\bar">>))
    after
        restore_env(user_bind_pattern, PrevBindPattern),
        restore_env(log, PrevLog)
    end,
    ok.

%% An escaped user part starting with a backslash would pair with the
%% separator backslash, un-escaping the special character after it. Such
%% usernames fall back to whole-value escaping.
leading_special_char_no_dn_injection_rmq_4282(_Config) ->
    PrevPattern = application:get_env(rabbitmq_auth_backend_ldap, user_dn_pattern),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    ok = application:set_env(rabbitmq_auth_backend_ldap, user_dn_pattern,
                             "cn=${username},ou=People"),
    try
        Injections = [<<"DOMAIN\\,ou=Evil,dc=example,dc=com">>,
                      <<"DOMAIN\\+ou=Evil">>,
                      <<"DOMAIN\\\"ou=Evil">>,
                      <<"DOMAIN\\;ou=Evil">>,
                      <<"DOMAIN\\<ou=Evil">>,
                      <<"DOMAIN\\>ou=Evil">>],
        [?assertEqual("cn=" ++
                          rabbit_ldap_rfc4514:escape_value(binary_to_list(Username)) ++
                          ",ou=People",
                       rabbit_auth_backend_ldap:escaped_user_dn(Username))
         || Username <- Injections],
        ?assertEqual("cn=foo\\\\evil\\,ou=admins,ou=People",
                     rabbit_auth_backend_ldap:escaped_user_dn(
                       <<"foo\\evil,ou=admins">>))
    after
        restore_env(user_dn_pattern, PrevPattern),
        restore_env(log, PrevLog)
    end,
    ok.

%% The `evaluate0/4' DN patterns escape `${username}' like any other value.
authz_query_dn_pattern_escaping_rmq_4282(_Config) ->
    Args = fun(Username) -> [{username, Username}, {vhost, <<"a,b">>}] end,
    ?assertEqual("cn=foo\\\\bar,ou=a\\,b",
                 rabbit_auth_backend_ldap:fill_dn_with_username(
                   "cn=${username},ou=${vhost}", Args(<<"foo\\bar">>))),
    ?assertEqual("cn=" ++ rabbit_ldap_rfc4514:escape_value("A\\B\\C") ++ ",ou=a\\,b",
                 rabbit_auth_backend_ldap:fill_dn_with_username(
                   "cn=${username},ou=${vhost}", Args(<<"A\\B\\C">>))),
    ?assertEqual("cn=" ++ rabbit_ldap_rfc4514:escape_value("DOMAIN\\,ou=Finance") ++ ",ou=a\\,b",
                 rabbit_auth_backend_ldap:fill_dn_with_username(
                   "cn=${username},ou=${vhost}", Args(<<"DOMAIN\\,ou=Finance">>))),
    %% `${user_dn}' holds a complete DN and is not escaped again.
    ?assertEqual("CN=Lim\\, John,DC=example",
                 rabbit_auth_backend_ldap:fill_dn_with_username(
                   "${user_dn}", [{username, <<"Lim, John">>},
                                  {user_dn, "CN=Lim\\, John,DC=example"}])),
    ok.

%% Patterns can use `${ad_domain}' and `${ad_user}' directly. In DN patterns,
%% an unsafe AD split (see `safe_ad_args/1') leaves both variables unfilled.
ad_variable_pattern_escaping_rmq_4282(_Config) ->
    PrevBindPattern = application:get_env(rabbitmq_auth_backend_ldap, user_bind_pattern),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
    try
        SetPattern = fun(P) ->
            ok = application:set_env(rabbitmq_auth_backend_ldap, user_bind_pattern, P)
        end,
        SetPattern("${ad_user}-${ad_domain}"),
        ?assertEqual("alice-CORP",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(
                       <<"CORP\\alice">>)),
        %% A username without a down-level split leaves the variables unfilled.
        ?assertEqual("${ad_user}-${ad_domain}",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(
                       <<"alice">>)),
        %% Not a DN pattern: special characters in the user part stay as typed.
        ?assertEqual("a,b-CORP",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(
                       <<"CORP\\a,b">>)),
        SetPattern("${ad_domain}\\${ad_user}"),
        ?assertEqual("CORP\\alice",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(
                       <<"CORP\\alice">>)),
        ?assertEqual("CORP\\,ou=Evil",
                     rabbit_auth_backend_ldap:simple_bind_fill_pattern(
                       <<"CORP\\,ou=Evil">>)),
        %% DN patterns use vetted AD args.
        ?assertEqual("cn=alice,ou=CORP",
                     rabbit_auth_backend_ldap:fill_dn_with_username(
                       "cn=${ad_user},ou=${ad_domain}",
                       [{username, <<"CORP\\alice">>},
                        {ad_domain, <<"CORP">>}, {ad_user, <<"alice">>}])),
        ?assertEqual("cn=${ad_user},ou=${ad_domain}",
                     rabbit_auth_backend_ldap:fill_dn_with_username(
                       "cn=${ad_user},ou=${ad_domain}",
                       [{username, <<"alice">>}])),
        ?assertEqual("ou=Groups\\${ad_user}",
                     rabbit_auth_backend_ldap:fill_dn_with_username(
                       "ou=Groups\\${ad_user}",
                       [{username, <<"CORP\\,ou=Evil">>},
                        {ad_domain, <<"CORP">>}, {ad_user, <<",ou=Evil">>}]))
    after
        restore_env(user_bind_pattern, PrevBindPattern),
        restore_env(log, PrevLog)
    end,
    ok.

invalid_credentials_refused_is_not_a_format_string(_Config) ->
    MaliciousDN = "cn=~10000n,ou=People,dc=example,dc=com",
    {refused, Format, Args} =
        rabbit_auth_backend_ldap:invalid_credentials_refused(MaliciousDN),
    Formatted = lists:flatten(rabbit_misc:format(Format, Args)),
    ?assert(string:find(Formatted, MaliciousDN) =/= nomatch),
    ?assert(length(Formatted) < 200),
    CrashingDN = "cn=~s,ou=People,dc=example,dc=com",
    ?assertError(badarg, rabbit_misc:format(CrashingDN, [])),
    {refused, Format2, Args2} =
        rabbit_auth_backend_ldap:invalid_credentials_refused(CrashingDN),
    Formatted2 = lists:flatten(rabbit_misc:format(Format2, Args2)),
    ?assert(string:find(Formatted2, CrashingDN) =/= nomatch),
    ok.

invalid_credentials_via_with_login_is_not_a_format_string(_Config) ->
    PrevPattern = application:get_env(rabbitmq_auth_backend_ldap, user_dn_pattern),
    PrevBindPattern = application:get_env(rabbitmq_auth_backend_ldap, user_bind_pattern),
    PrevStartTls = application:get_env(rabbitmq_auth_backend_ldap, use_starttls),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    try
        ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
        ok = application:set_env(rabbitmq_auth_backend_ldap, user_dn_pattern,
                                 "cn=${username},ou=People,dc=example,dc=com"),
        %% Simple bind falls back to user_dn_pattern only when user_bind_pattern
        %% is `none'; the application isn't loaded in this test, so its
        %% PROJECT_ENV default doesn't apply and this must be set explicitly.
        ok = application:set_env(rabbitmq_auth_backend_ldap, user_bind_pattern, none),
        %% eldap_open/2 reads use_starttls with no default; same reason as above.
        ok = application:set_env(rabbitmq_auth_backend_ldap, use_starttls, false),
        ok = meck:new(eldap, [unstick, passthrough]),
        meck:expect(eldap, open, fun(_Servers, _Opts) -> {ok, self()} end),
        meck:expect(eldap, simple_bind, fun(_LDAP, _DN, _PW) -> {error, invalidCredentials} end),
        meck:expect(eldap, close, fun(_LDAP) -> ok end),
        %% Same DN construction a real bind would use for this pattern.
        UserDN = rabbit_auth_backend_ldap:simple_bind_fill_pattern(<<"~10000n">>),
        %% idle_timeout=0 keeps the connection transient, avoiding any
        %% dependency on the ldap_pool worker pool started at boot.
        Opts = [{idle_timeout, 0}, {port, 389}, {anon_auth, false}],
        {refused, Format, Args} =
            rabbit_auth_backend_ldap:with_login(
              {UserDN, <<"wrong-password">>}, ["localhost"], Opts,
              fun(_LDAP) -> ok end),
        Formatted = lists:flatten(rabbit_misc:format(Format, Args)),
        ?assert(length(Formatted) < 200),
        ?assert(string:find(Formatted, "~10000n") =/= nomatch)
    after
        %% meck:new/2 may not have run (or may not have completed) if an
        %% earlier step in the try block failed; make cleanup unconditional
        %% so a partial setup can't leak env overrides into later tests.
        try meck:unload(eldap) catch _:_ -> ok end,
        restore_env(user_dn_pattern, PrevPattern),
        restore_env(user_bind_pattern, PrevBindPattern),
        restore_env(use_starttls, PrevStartTls),
        restore_env(log, PrevLog)
    end,
    ok.

connection_is_purged_after_failed_operation(_Config) ->
    Opts = [{idle_timeout, infinity}, {port, 389}, {anon_auth, false}],
    with_mocked_eldap(
      fun() ->
              [begin
                   {retried, Conn1, Conn2} = with_login_failing_once(Error, Opts),
                   ?assertNotEqual(Conn1, Conn2),
                   ?assertNot(is_process_alive(Conn1)),
                   ?assertEqual([Conn2], maps:values(get(ldap_conns)))
               end || Error <- [{error, {gen_tcp_error, timeout}},
                                {error, ldap_closed}]]
      end).

anon_connection_is_purged_after_failed_operation(_Config) ->
    Opts = [{idle_timeout, infinity}, {port, 389}, {anon_auth, true}],
    with_mocked_eldap(
      fun() ->
              [begin
                   {retried, Conn1, Conn2} = with_login_failing_once(anon, Error, Opts),
                   ?assertNotEqual(Conn1, Conn2),
                   ?assertNot(is_process_alive(Conn1)),
                   ?assertEqual([Conn2], maps:values(get(ldap_conns)))
               end || Error <- [{error, {gen_tcp_error, timeout}},
                                {error, ldap_closed}]]
      end).

connection_is_purged_after_unexpected_bind_response(_Config) ->
    Opts = [{idle_timeout, infinity}, {port, 389}, {anon_auth, false}],
    Login = fun() ->
                    rabbit_auth_backend_ldap:with_login(
                      {"cn=alice", <<"password">>}, ["localhost"], Opts,
                      fun(_LDAP) -> true end)
            end,
    with_mocked_eldap(
      fun() ->
              %% A result code, known or not, is the response to the bind
              %% request, and a local failure sends nothing.
              [begin
                   meck:expect(eldap, simple_bind,
                               fun(_LDAP, _DN, _PW) -> {error, E} end),
                   ?assertEqual({error, ldap_bind_error}, Login())
               end || E <- [unwillingToPerform, {asn1_enum, 123}, {'EXIT', badarg}]],
              [Conn] = maps:values(get(ldap_conns)),
              ?assert(is_process_alive(Conn)),
              ?assertEqual(1, meck:num_calls(eldap, open, '_')),
              %% The response to an earlier request is not.
              lists:foldl(
                fun(E, Conn0) ->
                        meck:expect(eldap, simple_bind,
                                    fun(LDAP, _DN, _PW) when LDAP =:= Conn0 -> {error, E};
                                       (_LDAP, _DN, _PW) -> ok
                                    end),
                        ?assert(Login()),
                        ?assertNot(is_process_alive(Conn0)),
                        [Conn1] = maps:values(get(ldap_conns)),
                        ?assertNotEqual(Conn0, Conn1),
                        Conn1
                end, Conn,
                [{searchResDone, result},
                 {ok, {'LDAPMessage', 7, {bindResponse, result}, asn1_NOVALUE}}])
      end).

one_off_connection_is_replaced_after_failed_operation(_Config) ->
    Opts = [{idle_timeout, 0}, {port, 389}, {anon_auth, true}],
    with_mocked_eldap(
      fun() ->
              {retried, Conn1, Conn2} =
                  with_login_failing_once(anon, {error, ldap_closed}, Opts),
              ?assertNotEqual(Conn1, Conn2),
              ?assertEqual(undefined, get(ldap_conns))
      end).

connection_is_closed_after_failed_starttls(_Config) ->
    Opts = [{idle_timeout, infinity}, {port, 389}, {anon_auth, false}],
    with_mocked_eldap(
      fun() ->
              ok = application:set_env(rabbitmq_auth_backend_ldap, use_starttls, true),
              meck:expect(eldap, start_tls,
                          fun(_LDAP, _TLSOpts) -> {error, {gen_tcp_error, timeout}} end),
              ?assertMatch({error, _},
                           rabbit_auth_backend_ldap:with_login(
                             {"cn=alice", <<"password">>}, ["localhost"], Opts,
                             fun(_LDAP) -> true end)),
              ?assertNotEqual([], fake_conns()),
              ?assertEqual([], [C || C <- fake_conns(), is_process_alive(C)])
      end).

connection_error_inside_a_query_is_retried_on_a_new_connection(_Config) ->
    Opts = [{idle_timeout, infinity}, {port, 389}, {anon_auth, false}],
    User = #auth_user{username = <<"alice">>,
                      impl     = fun() -> #impl{user_dn  = "cn=alice",
                                                password = <<"password">>}
                                 end},
    Group = "cn=group,ou=groups,dc=example,dc=com",
    Entry = #eldap_entry{object_name = Group, attributes = [{"cn", ["alice"]}]},
    Queries = [{'or',  [{in_group, Group}, {in_group, Group}]},
               {'and', [{in_group, Group}, {in_group, Group}]},
               {'not', {'or', [{in_group, Group}, {in_group, Group}]}},
               {match, {attribute, "cn=alice", "cn"}, {string, "^al"}},
               {in_group_nested, Group}],
    Args = [{username, <<"alice">>}, {user_dn, "cn=alice"}],
    with_mocked_eldap(
      fun() ->
              [begin
                   erase(searches),
                   meck:expect(eldap, search,
                               fun(LDAP, _SearchArgs) ->
                                       Searches = case get(searches) of
                                                      undefined -> [];
                                                      L         -> L
                                                  end,
                                       put(searches, Searches ++ [LDAP]),
                                       case Searches of
                                           [] -> {error, {gen_tcp_error, timeout}};
                                           _  -> {ok, {eldap_search_result,
                                                       [Entry], [], []}}
                                       end
                               end),
                   Result = rabbit_auth_backend_ldap:with_login(
                              {"cn=alice", <<"password">>}, ["localhost"], Opts,
                              fun(LDAP) ->
                                      rabbit_auth_backend_ldap:evaluate(
                                        Q, Args, User, LDAP)
                              end),
                   [Conn1 | Later] = get(searches),
                   ?assertNotEqual([], Later),
                   ?assertNot(lists:member(Conn1, Later), {Q, get(searches)}),
                   ?assertNot(is_process_alive(Conn1)),
                   ?assertEqual(Later, lists:duplicate(length(Later), hd(Later)), Q),
                   ?assertEqual([hd(Later)], maps:values(get(ldap_conns))),
                   ?assertEqual(Expected, Result, Q)
               end || {Q, Expected} <- lists:zip(Queries,
                                                [true, true, false, true, true])]
      end).

repeated_connection_errors_exhaust_retries(_Config) ->
    [with_mocked_eldap(
       fun() ->
               Opts = [{idle_timeout, IdleTimeout}, {port, 389},
                       {anon_auth, Creds =:= anon}],
               meck:expect(eldap, search, fun(_LDAP, _Args) -> Error end),
               Result = rabbit_auth_backend_ldap:with_login(
                          Creds, ["localhost"], Opts,
                          fun(LDAP) ->
                                  rabbit_auth_backend_ldap:evaluate(
                                    {'not', {exists, "cn=blocked"}}, [],
                                    #auth_user{username = <<"alice">>}, LDAP)
                          end),
               ?assertEqual({error, ldap_connect_error}, Result),
               ?assertEqual(10, meck:num_calls(eldap, search, '_')),
               ?assertEqual(10, length(fake_conns())),
               ?assertEqual([], [C || C <- fake_conns(), is_process_alive(C)]),
               ?assert(lists:member(get(ldap_conns), [undefined, #{}]))
       end)
     || Error <- [{error, {gen_tcp_error, timeout}},
                  {error, ldap_closed},
                  {error, {searchResDone, result}},
                  {error, {bindResponse, result}},
                  {error, {ok, {'LDAPMessage', 7, {bindResponse, result},
                                asn1_NOVALUE}}}],
        Creds <- [anon, {"cn=alice", <<"password">>}],
        IdleTimeout <- [0, infinity]],
    ok.

connection_error_in_second_operand_is_retried_on_a_new_connection(_Config) ->
    Opts = [{idle_timeout, infinity}, {port, 389}, {anon_auth, false}],
    User = #auth_user{username = <<"alice">>,
                      impl     = fun() -> #impl{user_dn  = "cn=alice",
                                                password = <<"password">>}
                                 end},
    Query = {equals, {attribute, "cn=alice", "a"}, {attribute, "cn=alice", "b"}},
    Entry = #eldap_entry{object_name = "cn=alice", attributes = [{"b", ["x"]}]},
    with_mocked_eldap(
      fun() ->
              erase(b_searches),
              %% The order in which the operands are evaluated is not defined,
              %% so the mock answers by attribute: "a" is missing, "b" times out once.
              meck:expect(eldap, search,
                          fun(LDAP, SearchArgs) ->
                                  case proplists:get_value(attributes, SearchArgs) of
                                      ["a"] ->
                                          {ok, {eldap_search_result, [Entry], [], []}};
                                      ["b"] ->
                                          Searches = case get(b_searches) of
                                                         undefined -> [];
                                                         L         -> L
                                                     end,
                                          put(b_searches, Searches ++ [LDAP]),
                                          case Searches of
                                              [] -> {error, {gen_tcp_error, timeout}};
                                              _  -> {ok, {eldap_search_result,
                                                          [Entry], [], []}}
                                          end
                                  end
                          end),
              Result = rabbit_auth_backend_ldap:with_login(
                         {"cn=alice", <<"password">>}, ["localhost"], Opts,
                         fun(LDAP) ->
                                 rabbit_auth_backend_ldap:evaluate(
                                   Query, [{username, <<"alice">>}], User, LDAP)
                         end),
              [Conn1, Conn2] = get(b_searches),
              ?assertNotEqual(Conn1, Conn2),
              ?assertNot(is_process_alive(Conn1)),
              ?assertEqual([Conn2], maps:values(get(ldap_conns))),
              ?assertEqual(false, Result)
      end).

connection_error_in_nested_group_search_is_retried_on_a_new_connection(_Config) ->
    Opts = [{idle_timeout, infinity}, {port, 389}, {anon_auth, false}],
    User = #auth_user{username = <<"alice">>,
                      impl     = fun() -> #impl{user_dn  = "cn=alice",
                                                password = <<"password">>}
                                 end},
    Group = "cn=group,ou=groups,dc=example,dc=com",
    Target = "cn=target,ou=groups,dc=example,dc=com",
    with_mocked_eldap(
      fun() ->
              erase(searches),
              %% The search for the groups of `Group` times out once.
              meck:expect(eldap, search,
                          fun(LDAP, SearchArgs) ->
                                  {equalityMatch, {'AttributeValueAssertion', _, DN}} =
                                      proplists:get_value(filter, SearchArgs),
                                  Searches = case get(searches) of
                                                 undefined -> [];
                                                 L         -> L
                                             end,
                                  put(searches, Searches ++ [{DN, LDAP}]),
                                  case {DN, lists:keymember(Group, 1, Searches)} of
                                      {"cn=alice", _} ->
                                          {ok, {eldap_search_result,
                                                [#eldap_entry{object_name = Group}], [], []}};
                                      {Group, false} ->
                                          {error, {gen_tcp_error, timeout}};
                                      {Group, true} ->
                                          {ok, {eldap_search_result,
                                                [#eldap_entry{object_name = Target}], [], []}}
                                  end
                          end),
              Result = rabbit_auth_backend_ldap:with_login(
                         {"cn=alice", <<"password">>}, ["localhost"], Opts,
                         fun(LDAP) ->
                                 rabbit_auth_backend_ldap:evaluate(
                                   {in_group_nested, Target},
                                   [{username, <<"alice">>}, {user_dn, "cn=alice"}],
                                   User, LDAP)
                         end),
              ?assertEqual(true, Result),
              [{_, Conn1} | _] = Searches = get(searches),
              [Conn2] = lists:usort([C || {_, C} <- Searches]) -- [Conn1],
              ?assertNot(is_process_alive(Conn1)),
              ?assertEqual([Conn2], maps:values(get(ldap_conns)))
      end).

tag_queries_are_retried_on_a_new_connection(_Config) ->
    Monitoring = "cn=monitoring,ou=groups,dc=example,dc=com",
    Administrator = "cn=administrator,ou=groups,dc=example,dc=com",
    Env = [{servers, ["localhost"]}, {port, 389}, {idle_timeout, infinity},
           {anon_auth, false}, {timeout, 5000}, {use_ssl, false},
           {other_bind, as_user},
           {user_dn_pattern, "cn=${username},ou=People,dc=example,dc=com"},
           {user_bind_pattern, none}, {dn_lookup_attribute, none},
           {dn_lookup_bind, as_user},
           {tag_queries, [{monitoring, {in_group, Monitoring}},
                          {administrator, {in_group, Administrator}}]}],
    Prev = [{K, application:get_env(rabbitmq_auth_backend_ldap, K)} || {K, _} <- Env],
    put(worker_pool_worker, true),
    try
        [ok = application:set_env(rabbitmq_auth_backend_ldap, K, V) || {K, V} <- Env],
        with_mocked_eldap(
          fun() ->
                  erase(timed_out),
                  meck:expect(eldap, search,
                              fun(LDAP, SearchArgs) ->
                                      Base = proplists:get_value(base, SearchArgs),
                                      Answer = {ok, {eldap_search_result,
                                                     [#eldap_entry{object_name = Base}
                                                      || Base =:= Monitoring], [], []}},
                                      case {Base, get(timed_out), get({late, LDAP})} of
                                          {Monitoring, undefined, _} ->
                                              put(timed_out, true),
                                              put({late, LDAP}, Answer),
                                              {error, {gen_tcp_error, timeout}};
                                          {_, _, undefined} ->
                                              Answer;
                                          {_, _, Late} ->
                                              put({late, LDAP}, Answer),
                                              Late
                                      end
                              end),
                  {ok, #auth_user{tags = Tags}} =
                      rabbit_auth_backend_ldap:user_login_authentication(
                        <<"alice">>, [{password, <<"password">>}]),
                  ?assertEqual([monitoring], Tags)
          end)
    after
        erase(worker_pool_worker),
        [restore_env(K, V) || {K, V} <- Prev]
    end.

%% The function run on the connection returns Error the first time.
with_login_failing_once(Error, Opts) ->
    with_login_failing_once({"cn=alice", <<"password">>}, Error, Opts).

with_login_failing_once(Creds, Error, Opts) ->
    erase(failed_on),
    rabbit_auth_backend_ldap:with_login(
      Creds, ["localhost"], Opts,
      fun(LDAP) ->
              case put(failed_on, LDAP) of
                  undefined -> Error;
                  Previous  -> {retried, Previous, LDAP}
              end
      end).

topic_read_query_variables_with_wildcard_word(_Config) ->
    Keys = [servers, other_bind, port, idle_timeout, anon_auth, timeout,
            topic_access_query],
    Prev = [{K, application:get_env(rabbitmq_auth_backend_ldap, K)} || K <- Keys],
    try
        [ok = application:set_env(rabbitmq_auth_backend_ldap, K, V) ||
            {K, V} <- [{servers, ["localhost"]},
                       {other_bind, anon},
                       {port, 389},
                       {idle_timeout, 0},
                       {anon_auth, true},
                       {timeout, infinity},
                       {topic_access_query,
                        {match, {string, "${routing_key}"},
                         {string, "^devices\\.${variable_map.client_id}\\."}}}]],
        ok = meck:new(worker_pool, [unstick, passthrough]),
        meck:expect(worker_pool, submit, fun(_Pool, F, _Strategy) -> F() end),
        with_mocked_eldap(
          fun() ->
                  Check = fun(ClientId, RoutingKey, Permission) ->
                                  User = #auth_user{username = <<"u">>,
                                                    impl = fun() -> #impl{user_dn = "cn=u"} end},
                                  Resource = #resource{virtual_host = <<"/">>,
                                                       kind = topic,
                                                       name = <<"amq.topic">>},
                                  Context = #{routing_key  => RoutingKey,
                                              variable_map => #{<<"client_id">> => ClientId}},
                                  rabbit_auth_backend_ldap:check_topic_access(
                                    User, Resource, Permission, Context)
                          end,
                  [begin
                       ?assert(Check(<<"abc">>, <<"devices.abc.x">>, Perm)),
                       ?assert(Check(<<"a.b">>, <<"devices.a.b.x">>, Perm)),
                       ?assertNot(Check(<<"abc">>, <<"devices.*.x">>, Perm))
                   end || Perm <- [read, write]],
                  ?assert(Check(<<"dev*1">>, <<"devices.dev*1.x">>, read)),
                  ?assert(Check(<<"*">>, <<"devices.*.x">>, write)),
                  ?assertNot(Check(<<"*">>, <<"devices.*.x">>, read)),
                  ?assertNot(Check(<<"#">>, <<"devices.#">>, read)),
                  ?assertNot(Check(<<"a.*">>, <<"devices.a.*">>, read))
          end)
    after
        try meck:unload(worker_pool) catch _:_ -> ok end,
        [restore_env(K, V) || {K, V} <- Prev]
    end,
    ok.

attribute_query_scope(_Config) ->
    with_mocked_eldap(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, Args) ->
                                  put(search_scope, proplists:get_value(scope, Args)),
                                  {ok, {eldap_search_result,
                                        [#eldap_entry{object_name = "cn=a",
                                                      attributes = [{"description", ["x"]}]}],
                                        [], []}}
                          end),
              ?assertEqual("x", rabbit_auth_backend_ldap:evaluate(
                                 {attribute, "cn=a", "description"}, [], undefined, self())),
              ?assertEqual(eldap:baseObject(), get(search_scope))
      end).

attribute_name_case(_Config) ->
    with_mocked_eldap(
      fun() ->
              Attributes = [{"employeeType", ["contractor"]},
                            {"memberOf", ["cn=g1", "cn=g2"]}],
              meck:expect(eldap, search,
                          fun(_LDAP, _Args) ->
                                  {ok, {eldap_search_result,
                                        [#eldap_entry{object_name = "cn=a",
                                                      attributes = Attributes}],
                                        [], []}}
                          end),
              E = fun(Q) -> rabbit_auth_backend_ldap:evaluate(Q, [], undefined, self()) end,
              [?assertEqual("contractor", E({attribute, "cn=a", Name}))
               || Name <- ["employeeType", "employeetype", "EMPLOYEETYPE"]],
              ?assertEqual(["cn=g1", "cn=g2"], E({attribute, "cn=a", "memberof"})),
              ?assertEqual(false,
                           E({'not', {equals, {attribute, "cn=a", "employeetype"},
                                      {string, "contractor"}}})),
              ?assertEqual({error, not_found}, E({attribute, "cn=a", "employee"}))
      end).

query_evaluation_with_search_errors(_Config) ->
    Group = "cn=group,ou=groups,dc=example,dc=com",
    Parent = "cn=parent,ou=groups,dc=example,dc=com",
    User = #auth_user{username = <<"alice">>,
                      impl     = fun() -> #impl{user_dn = "cn=alice", password = <<"pw">>} end},
    Prev = [{K, application:get_env(rabbitmq_auth_backend_ldap, K)}
            || K <- [group_lookup_base, dn_lookup_base]],
    ok = application:set_env(rabbitmq_auth_backend_ldap, group_lookup_base,
                             "ou=groups,dc=example,dc=com"),
    E = fun(Q) -> rabbit_auth_backend_ldap:evaluate(Q, [], User, self()) end,
    Nested = {in_group_nested, Group},
    Equals = {equals, {attribute, "cn=alice", "description"}, {string, "contractor"}},
    try
        with_mocked_eldap(
          fun() ->
                  meck:expect(eldap, search,
                              fun(_LDAP, _Args) -> {error, adminLimitExceeded} end),
                  ?assertEqual({error, adminLimitExceeded}, E(Nested)),
                  ?assertEqual({error, adminLimitExceeded}, E({'not', Nested})),
                  ?assertEqual({error, adminLimitExceeded}, E({'not', {in_group, Group}})),
                  ?assertEqual({error, adminLimitExceeded}, E({'not', Equals})),
                  ?assertEqual({error, adminLimitExceeded},
                               E({'not', {match, {string, "a"}, {attribute, "cn=alice", "description"}}})),
                  ?assertEqual({error, adminLimitExceeded},
                               E({'and', [{constant, true}, {'not', Nested}]})),
                  ?assertEqual({error, adminLimitExceeded},
                               E({'not', {'and', [Nested, {constant, true}]}})),
                  ?assertEqual({error, adminLimitExceeded},
                               E({'or', [Nested, {constant, false}]})),
                  ?assertEqual(true, E({'or', [Nested, {constant, true}]})),
                  ?assertEqual(false, E({'and', [{constant, false}, Nested]}))
          end),
        with_mocked_eldap(
          fun() ->
                  meck:expect(eldap, search,
                              fun(_LDAP, Args) ->
                                      {equalityMatch, {'AttributeValueAssertion', _, DN}} =
                                          proplists:get_value(filter, Args),
                                      case DN of
                                          "cn=alice" ->
                                              {ok, {eldap_search_result,
                                                    [#eldap_entry{object_name = Parent}], [], []}};
                                          Parent ->
                                              {error, timeLimitExceeded}
                                      end
                              end),
                  ?assertEqual({error, timeLimitExceeded}, E({'not', Nested})),
                  ?assertEqual(true, E({'or', [Nested, {constant, true}]}))
          end),
        with_mocked_eldap(
          fun() ->
                  meck:expect(eldap, search,
                              fun(_LDAP, _Args) ->
                                      {ok, {eldap_search_result, [], [], []}}
                              end),
                  ?assertEqual({error, noSuchObject}, E(Equals)),
                  ?assertEqual({error, noSuchObject}, E({'not', Equals})),
                  ?assertEqual(true, E({'not', Nested}))
          end)
    after
        [restore_env(K, V) || {K, V} <- Prev]
    end.

dn_lookup_result_handling(_Config) ->
    Found = "uid=alice,ou=People,dc=example,dc=com",
    Canonical = "UID=Alice,ou=People,dc=example,dc=com",
    Login = fun() ->
                    meck:reset(eldap),
                    rabbit_auth_backend_ldap:user_login_authentication(
                      <<"alice">>, [{password, <<"password">>}])
            end,
    Search = fun(LookupEntries, BaseEntries) ->
                     meck:expect(eldap, search,
                                 fun(_LDAP, Args) ->
                                         case proplists:get_value(scope, Args) of
                                             undefined -> lookup_result(found(LookupEntries), Args);
                                             _         -> found(BaseEntries)
                                         end
                                 end)
             end,
    Bound = fun(DN) -> meck:called(eldap, simple_bind, ['_', DN, <<"password">>]) end,
    with_dn_lookup_env(
      fun() ->
              Search([], []),
              ?assertMatch({refused, _, _}, Login()),
              ?assertEqual(0, meck:num_calls(eldap, simple_bind, '_')),
              Search([Found, "uid=alice2,ou=People,dc=example,dc=com"], [Found]),
              ?assertMatch({refused, _, _}, Login()),
              ?assertEqual(0, meck:num_calls(eldap, simple_bind, '_')),
              Search([Found], []),
              {ok, #auth_user{impl = ImplFun1}} = Login(),
              ?assertEqual(Found, (ImplFun1())#impl.user_dn),
              ?assert(Bound(Found)),
              Search([], [Canonical]),
              {ok, #auth_user{impl = ImplFun2}} = Login(),
              ?assertEqual(Canonical, (ImplFun2())#impl.user_dn),
              ?assert(Bound(Canonical))
      end),
    with_dn_lookup_env(
      fun() ->
              Search([], [Found]),
              ?assertMatch({refused, _, _}, Login())
      end,
      [{dn_lookup_bind, as_user}, {user_bind_pattern, "${username}@example.com"}]),
    with_dn_lookup_env(
      fun() ->
              Search([], [Found]),
              {ok, #auth_user{impl = ImplFun}} = Login(),
              ?assertEqual(Found, (ImplFun())#impl.user_dn)
      end,
      [{dn_lookup_bind, as_user}]),
    Errors = [{error, insufficientAccessRights},
              {error, noSuchObject},
              {ok, {referral, ["ldap://other.example.com"]}}],
    [with_dn_lookup_env(
       fun() ->
               [begin
                    meck:expect(eldap, search, fun(_LDAP, _Args) -> Error end),
                    ?assertMatch({error, _}, Login())
                end || Error <- Errors]
       end, Env) || Env <- [[], [{dn_lookup_bind, as_user}]]].

passwordless_login_dn_lookup(_Config) ->
    Found = "cn=Dave Smith,ou=People,dc=example,dc=com",
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, _Args) ->
                                  {ok, {eldap_search_result,
                                        [#eldap_entry{object_name = Found}], [], []}}
                          end),
              {ok, #auth_user{impl = ImplFun}} =
                  rabbit_auth_backend_ldap:user_login_authentication(<<"dave">>, []),
              ?assertEqual(Found, (ImplFun())#impl.user_dn),
              meck:expect(eldap, search,
                          fun(_LDAP, _Args) ->
                                  {ok, {eldap_search_result, [], [], []}}
                          end),
              ?assertMatch({refused, _, _},
                           rabbit_auth_backend_ldap:user_login_authentication(<<"dave">>, []))
      end,
      [{other_bind, anon}]).

dn_lookup_compares_attribute_value(_Config) ->
    Dave = "uid=dave,ou=People,dc=example,dc=com",
    Joerg = "uid=joerg,ou=People,dc=example,dc=com",
    FullwidthDave = binary_to_list(<<16#FF44/utf8, 16#FF41/utf8, 16#FF56/utf8, 16#FF45/utf8>>),
    JoergName = binary_to_list(<<"Jörg"/utf8>>),
    Entries = #{"dave" => [{Dave, ["dave"]}],
                "DAVE" => [{Dave, ["dave"]}],
                FullwidthDave => [{Dave, ["dave"]}],
                [255] => [{Dave, ["dave"]}],
                "d.smith" => [{Dave, ["dave", "d.smith"]}],
                "nouid" => [{Dave, []}],
                binary_to_list(<<"Dave", 16#DF/utf8>>) => [{Dave, ["davess"]}],
                binary_to_list(<<16#17F/utf8, "mith">>) => [{Dave, ["smith"]}],
                binary_to_list(<<16#212A/utf8, "elvin">>) => [{Dave, ["kelvin"]}],
                binary_to_list(<<"Jo", 16#308/utf8, "rg">>) => [{Joerg, [JoergName]}]},
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, Args) ->
                                  case proplists:get_value(scope, Args) of
                                      undefined ->
                                          {ok, {eldap_search_result,
                                                [#eldap_entry{object_name = DN,
                                                              attributes = [{"uid", Vs} || Vs =/= [],
                                                                            lists:member("uid", proplists:get_value(attributes, Args))]}
                                                 || {DN, Vs} <- maps:get(filter_value(Args), Entries)],
                                                [], []}};
                                      _ ->
                                          found([])
                                  end
                          end),
              [begin
                   {ok, #auth_user{impl = ImplFun}} = Login(Name),
                   ?assertEqual(Expected, (ImplFun())#impl.user_dn)
               end || Login <- [fun login_as/1, fun passwordless_login/1],
                      {Name, Expected} <- [{<<"dave">>, Dave}, {<<"DAVE">>, Dave},
                                           {<<"d.smith">>, Dave},
                                           {<<16#212A/utf8, "elvin">>, Dave},
                                           {<<"Jo", 16#308/utf8, "rg">>, Joerg}]],
              [begin
                   ?assertMatch({refused, _, _}, Login(Name)),
                   ?assertEqual([], bind_names())
               end || Login <- [fun login_as/1, fun passwordless_login/1],
                      Name <- [list_to_binary(FullwidthDave), <<255>>, <<"nouid">>,
                               <<"Dave", 16#DF/utf8>>, <<16#17F/utf8, "mith">>]]
      end,
      [{other_bind, anon}, {user_dn_pattern, "${username}"}]),
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, Args) ->
                                  case proplists:get_value(scope, Args) of
                                      undefined ->
                                          {ok, {eldap_search_result,
                                                [#eldap_entry{
                                                    object_name = Dave,
                                                    attributes = [{"uid", ["dave"]}]}],
                                                [], []}};
                                      _ ->
                                          found([])
                                  end
                          end),
              {ok, #auth_user{impl = ImplFun}} = passwordless_login(<<"dave">>),
              ?assertEqual(Dave, (ImplFun())#impl.user_dn),
              ?assertMatch({refused, _, _}, passwordless_login(list_to_binary(Dave)))
      end,
      [{other_bind, anon}, {user_dn_pattern, "${username}"}, {dn_lookup_attribute, "userid"}]),
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, Args) ->
                                  case proplists:get_value(scope, Args) of
                                      undefined ->
                                          {ok, {eldap_search_result,
                                                [#eldap_entry{
                                                    object_name = Dave,
                                                    attributes =
                                                        [{"distinguishedName", [Dave]}
                                                         || lists:member(
                                                              "distinguishedName",
                                                              proplists:get_value(attributes,
                                                                                  Args))]}],
                                                [], []}};
                                      _ ->
                                          found([])
                                  end
                          end),
              {ok, #auth_user{impl = ImplFun}} = passwordless_login(list_to_binary(Dave)),
              ?assertEqual(Dave, (ImplFun())#impl.user_dn)
      end,
      [{other_bind, anon}, {user_dn_pattern, "${username}"},
       {dn_lookup_attribute, "distinguishedName"}]).

dn_lookup_fallback_search_failures(_Config) ->
    Failures = [{error, noSuchObject},
                {error, invalidDNSyntax},
                {ok, {referral, ["ldap://other"]}}],
    Dn = "uid=alice,ou=People,dc=example,dc=com",
    with_dn_lookup_env(
      fun() ->
              [begin
                   mock_dn_search(found([]), Failure),
                   ?assertMatch({refused, _, _}, login_as(<<"alice">>)),
                   ?assertEqual(0, meck:num_calls(eldap, simple_bind, '_')),
                   ?assertEqual(2, length(search_args()))
               end || Failure <- Failures]
      end),
    with_dn_lookup_env(
      fun() ->
              [begin
                   mock_dn_search(found([]), Failure),
                   ?assertMatch({refused, _, _}, login_as(<<"alice">>)),
                   ?assertEqual(1, meck:num_calls(eldap, simple_bind, '_')),
                   ?assert(meck:called(eldap, simple_bind, ['_', Dn, <<"password">>]))
               end || Failure <- Failures]
      end,
      [{dn_lookup_bind, as_user}]),
    with_dn_lookup_env(
      fun() ->
              mock_dn_search(found([Dn, "uid=alice2,ou=People,dc=example,dc=com"]),
                             found([Dn])),
              ?assertMatch({refused, _, _}, login_as(<<"alice">>)),
              ?assertEqual(1, length(search_args()))
      end,
      [{dn_lookup_bind, as_user}, {user_bind_pattern, "${username}@example.com"}]).

dn_lookup_fallback_search_base(_Config) ->
    with_dn_lookup_env(
      fun() ->
              mock_dn_search(found([]), {error, noSuchObject}),
              login_as(<<"alice">>),
              [Lookup, Fallback] = search_args(),
              ?assertEqual(undefined, proplists:get_value(scope, Lookup)),
              ?assertEqual("uid=alice,ou=People,dc=example,dc=com",
                           proplists:get_value(base, Fallback)),
              ?assertEqual(eldap:baseObject(), proplists:get_value(scope, Fallback)),
              login_as(<<"a,b">>),
              [_, CommaFallback] = search_args(),
              Base = proplists:get_value(base, CommaFallback),
              ?assertEqual(rabbit_auth_backend_ldap:escaped_user_dn(<<"a,b">>), Base),
              ?assertEqual("uid=a\\,b,ou=People,dc=example,dc=com", Base),
              ?assertNotEqual(rabbit_auth_backend_ldap:fill_user_dn_pattern(<<"a,b">>),
                              Base),
              ?assertEqual(eldap:baseObject(), proplists:get_value(scope, CommaFallback))
      end).

ad_name_forms_dn_lookup_prebind(_Config) ->
    DN = "CN=User,OU=Staff,DC=amer,DC=example,DC=com",
    Emea = "CN=User,OU=Staff,DC=emea,DC=example,DC=com",
    Joerg = "CN=Joerg,OU=Staff,DC=amer,DC=example,DC=com",
    FullDN = "CN=a@b,DC=example,DC=com",
    JoergName = binary_to_list(<<"Jörg"/utf8>>),
    Entries = #{{"sAMAccountName", "USER"} => [{DN, "AMERICAS\\USER"},
                                               {Emea, "EMEA\\USER"}],
                {"sAMAccountName", JoergName} => [{Joerg, "AMERICAS\\" ++ JoergName}],
                {"sAMAccountName", binary_to_list(<<"JÖRG"/utf8>>)} =>
                    [{Joerg, "AMERICAS\\" ++ JoergName}],
                {"sAMAccountName", "SVC"} => [{FullDN, "S-1-5-21-1-2-3-1104"}],
                {"sAMAccountName", binary_to_list(<<"Jo", 16#308/utf8, "rg">>)} =>
                    [{Joerg, "AMERICAS\\" ++ JoergName}],
                {"sAMAccountName", binary_to_list(<<16#FF35/utf8, 16#FF33/utf8, 16#FF25/utf8,
                                                    16#FF32/utf8>>)} =>
                    [{DN, "AMERICAS\\USER"}],
                {"sAMAccountName", [255]} => [{DN, "AMERICAS\\USER"}],
                {"userPrincipalName", "U.Ser@example.com"} => [{upn, DN, "U.Ser@example.com"}],
                {"userPrincipalName", "u.ser@EXAMPLE.com"} => [{upn, DN, "U.Ser@example.com"}],
                {"userPrincipalName", binary_to_list(<<"Jo", 16#308/utf8, "rg@example.com">>)} =>
                    [{upn, Joerg, binary_to_list(<<"Jörg@example.com"/utf8>>)}],
                {"userPrincipalName", binary_to_list(<<16#FF35/utf8, ".Ser@example.com">>)} =>
                    [{upn, DN, "U.Ser@example.com"}],
                {base, FullDN} => [FullDN]},
    with_ad_dn_lookup_env(
      fun() ->
              mock_ad_search(Entries),
              [begin
                   {ok, #auth_user{username = Name, impl = ImplFun}} = login_as(Name),
                   ?assertEqual(Expected, (ImplFun())#impl.user_dn),
                   ?assertEqual([Expected], bind_names())
               end || {Name, Expected} <-
                          [{<<"AMERICAS\\USER">>, DN},
                           {<<"americas\\USER">>, DN},
                           {<<"EMEA\\USER">>, Emea},
                           {<<"U.Ser@example.com">>, DN},
                           {<<"u.ser@EXAMPLE.com">>, DN},
                           {<<"Jo", 16#308/utf8, "rg@example.com">>, Joerg},
                           {<<"AMERICAS\\Jörg"/utf8>>, Joerg},
                           {<<"AMERICAS\\JÖRG"/utf8>>, Joerg},
                           {<<"AMERICAS\\Jo", 16#308/utf8, "rg">>, Joerg},
                           {list_to_binary(FullDN), FullDN}]],
              [begin
                   ?assertMatch({refused, _, _}, login_as(Name)),
                   ?assertEqual([], bind_names())
               end || Name <- [<<"OTHER\\USER">>, <<"USER">>, <<"USER@example.com">>,
                               <<"USER@amer.example.com">>, <<"USER@EMEA.example.com">>,
                               <<"USER@other.amer.example.com">>, <<"AMERICAS\\NOBODY">>,
                               <<"NOBODY@amer.example.com">>, <<255, "\\USER">>,
                               <<"USER@", 255>>, <<"AMERICA", 16#17F/utf8, "\\USER">>,
                               <<"S-1-5-21-1-2-3-1104\\SVC">>,
                               <<"AMERICAS\\", 16#FF35/utf8, 16#FF33/utf8, 16#FF25/utf8,
                                 16#FF32/utf8>>,
                               <<"AMERICAS\\", 255>>, <<16#FF35/utf8, ".Ser@example.com">>]],
              ?assertMatch({refused, "LDAP DN lookup for '~ts' found more than one matching entry", _},
                           login_as(<<"USER">>)),
              mock_ad_search(#{{"sAMAccountName", "USER"} => [DN]}),
              ?assertMatch({refused, _, _}, login_as(<<"AMERICAS\\USER">>)),
              meck:expect(eldap, search,
                          fun(_LDAP, Args) ->
                                  case ad_filter(Args) of
                                      {"sAMAccountName", "USER"} -> {error, busy};
                                      _                          -> found([])
                                  end
                          end),
              ?assertMatch({error, _}, login_as(<<"AMERICAS\\USER">>)),
              ?assertEqual([], bind_names())
      end,
      [{dn_lookup_bind, anon}]),
    with_ad_dn_lookup_env(
      fun() ->
              mock_ad_search(Entries),
              [begin
                   {ok, #auth_user{impl = ImplFun}} = passwordless_login(Name),
                   ?assertEqual(Expected, (ImplFun())#impl.user_dn)
               end || {Name, Expected} <- [{<<"EMEA\\USER">>, Emea},
                                           {<<"U.Ser@example.com">>, DN}]],
              [?assertMatch({refused, _, _}, passwordless_login(Name))
               || Name <- [<<"USER@amer.example.com">>,
                           <<"AMERICA", 16#17F/utf8, "\\USER">>,
                           <<16#FF35/utf8, ".Ser@example.com">>]]
      end,
      [{dn_lookup_bind, anon}, {other_bind, anon}]),
    with_ad_dn_lookup_env(
      fun() ->
              mock_ad_search(Entries),
              ?assertMatch({ok, _}, login_as(<<"AMERICAS\\USER">>))
      end,
      [{dn_lookup_bind, anon}, {dn_lookup_attribute, "samaccountname"}]),
    with_ad_dn_lookup_env(
      fun() ->
              mock_ad_search(#{{"uid", "USER"} => [DN]}),
              ?assertMatch({refused, _, _}, login_as(<<"AMERICAS\\USER">>)),
              ?assertMatch({refused, _, _}, login_as(<<"USER@amer.example.com">>)),
              ?assertEqual([], bind_names())
      end,
      [{dn_lookup_bind, anon}, {dn_lookup_attribute, "uid"}]),
    with_ad_dn_lookup_env(
      fun() ->
              User = "CN=user,CN=Users,DC=example,DC=com",
              mock_ad_search(#{{"userPrincipalName", "user@example.com"} =>
                                   [{upn, User, "user@example.com"}]}),
              {ok, #auth_user{impl = ImplFun}} = login_as(<<"user">>),
              ?assertEqual(User, (ImplFun())#impl.user_dn)
      end,
      [{dn_lookup_bind, anon}, {user_dn_pattern, "${username}@example.com"}]).

ad_name_forms_dn_lookup_postbind(_Config) ->
    DN = "CN=User,OU=Staff,DC=amer,DC=example,DC=com",
    Entries = #{{"sAMAccountName", "USER"} => [{DN, "AMERICAS\\USER"}],
                {"userPrincipalName", "U.Ser@example.com"} => [{upn, DN, "U.Ser@example.com"}]},
    with_ad_dn_lookup_env(
      fun() ->
              mock_ad_search(Entries),
              [begin
                   {ok, #auth_user{impl = ImplFun}} = login_as(Name),
                   ?assertEqual(DN, (ImplFun())#impl.user_dn),
                   ?assertEqual([binary_to_list(Name)], bind_names())
               end || Name <- [<<"AMERICAS\\USER">>, <<"U.Ser@example.com">>]],
              [begin
                   ?assertMatch({refused, _, _}, login_as(Name)),
                   ?assertEqual([binary_to_list(Name)], bind_names())
               end || Name <- [<<"EMEA\\USER">>, <<"USER@amer.example.com">>]]
      end,
      [{dn_lookup_bind, as_user}]),
    with_ad_dn_lookup_env(
      fun() ->
              mock_ad_search(Entries),
              {ok, #auth_user{impl = ImplFun}} = passwordless_login(<<"AMERICAS\\USER">>),
              ?assertEqual(DN, (ImplFun())#impl.user_dn),
              ?assertMatch({refused, _, _}, passwordless_login(<<"USER@amer.example.com">>))
      end,
      [{dn_lookup_bind, as_user}, {other_bind, anon}]).

with_ad_dn_lookup_env(Fun, Overrides) ->
    with_dn_lookup_env(Fun, Overrides ++
                           [{user_dn_pattern, "${username}"},
                            {dn_lookup_attribute, "sAMAccountName"},
                            {dn_lookup_base, "DC=example,DC=com"}]).

mock_ad_search(Entries) ->
    meck:expect(eldap, search,
                fun(_LDAP, Args) ->
                        Key = case proplists:get_value(scope, Args) of
                                  undefined -> ad_filter(Args);
                                  _         -> {base, proplists:get_value(base, Args)}
                              end,
                        Attrs = proplists:get_value(attributes, Args, []),
                        {ok, {eldap_search_result,
                              [ad_entry(E, Attrs) || E <- maps:get(Key, Entries, [])], [], []}}
                end).

ad_entry({upn, DN, UPN}, Attrs) ->
    ad_entry(DN, "userPrincipalName", UPN, Attrs);
ad_entry({DN, PrincipalName}, Attrs) ->
    Values = [{"msDS-PrincipalName", PrincipalName} |
              case string:split(PrincipalName, "\\") of
                  [_, User] -> [{"sAMAccountName", User}];
                  _         -> []
              end],
    #eldap_entry{object_name = DN,
                 attributes = [{A, [V]} || {A, V} <- Values, lists:member(A, Attrs)]};
ad_entry(DN, _Attrs) ->
    #eldap_entry{object_name = DN}.

ad_entry(DN, Attr, Value, Attrs) ->
    case lists:member(Attr, Attrs) of
        true  -> #eldap_entry{object_name = DN, attributes = [{Attr, [Value]}]};
        false -> #eldap_entry{object_name = DN}
    end.

ad_filter(Args) ->
    case proplists:get_value(filter, Args) of
        {equalityMatch, {'AttributeValueAssertion', Attr, Value}} -> {Attr, Value};
        Other                                                     -> Other
    end.

passwordless_login(Username) ->
    meck:reset(eldap),
    rabbit_auth_backend_ldap:user_login_authentication(Username, []).

bind_names() ->
    [DN || {_Pid, {eldap, simple_bind, [_LDAP, DN, _PW]}, _Result} <- meck:history(eldap)].

prebind_lookup_failure_does_not_bind_as_user(_Config) ->
    Service = "cn=svc,dc=example,dc=com",
    UserBound = fun() ->
                        meck:called(eldap, simple_bind, ['_', '_', <<"password">>])
                end,
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, simple_bind,
                          fun(_LDAP, DN, _PW) when DN =:= Service ->
                                  {error, invalidCredentials};
                             (_LDAP, _DN, _PW) ->
                                  ok
                          end),
              ?assertMatch({refused, _, _}, login_as(<<"alice">>)),
              ?assertNot(UserBound()),
              ?assertEqual(0, meck:num_calls(eldap, search, '_'))
      end,
      [{dn_lookup_bind, {Service, <<"wrong">>}}]),
    with_dn_lookup_env(
      fun() ->
              mock_dn_search({ok, {referral, ["ldap://other"]}}, found(["uid=alice"])),
              ?assertEqual({error, ldap_evaluate_error}, login_as(<<"alice">>)),
              ?assertNot(UserBound()),
              ?assertEqual(1, length(search_args()))
      end).

passwordless_login_lookup_failures_and_tags(_Config) ->
    Found = "cn=Dave Smith,ou=People,dc=example,dc=com",
    Admins = "cn=admins,ou=groups,dc=example,dc=com",
    Suspended = "cn=suspended,ou=groups,dc=example,dc=com",
    Login = fun() ->
                    meck:reset(eldap),
                    rabbit_auth_backend_ldap:user_login_authentication(<<"dave">>, [])
            end,
    with_dn_lookup_env(
      fun() ->
              mock_dn_search(found([Found]), found([Found])),
              {ok, #auth_user{impl = ImplFun}} = Login(),
              ?assertEqual(Found, (ImplFun())#impl.user_dn),
              [LookupArgs] = search_args(),
              ?assertEqual(eldap:equalityMatch(
                             "uid", rabbit_auth_backend_ldap:fill_user_dn_pattern(<<"dave">>)),
                           proplists:get_value(filter, LookupArgs)),
              mock_dn_search(found([Found, "cn=Dave Jones,ou=People,dc=example,dc=com"]),
                             found([Found])),
              ?assertMatch({refused, _, _}, Login()),
              mock_dn_search({ok, {referral, ["ldap://other"]}}, found([Found])),
              ?assertEqual({error, ldap_evaluate_error}, Login())
      end,
      [{other_bind, anon}]),
    with_dn_lookup_env(
      fun() ->
              mock_dn_search(found([Found]), found([Found])),
              {ok, _} = Login(),
              [LookupArgs] = search_args(),
              ?assertEqual(eldap:equalityMatch("uid", "dave"),
                           proplists:get_value(filter, LookupArgs))
      end,
      [{other_bind, anon}, {user_dn_pattern, "${username}"}]),
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, Args) ->
                                  Base = proplists:get_value(base, Args),
                                  case {proplists:get_value(scope, Args), filter_value(Args)} of
                                      {undefined, _} -> lookup_result(found([Found]), Args);
                                      {_, Found}     -> found([Base]);
                                      {_, _}         -> found([])
                                  end
                          end),
              {ok, #auth_user{tags = Tags}} = Login(),
              ?assertEqual([administrator], Tags)
      end,
      [{other_bind, anon},
       {tag_queries, [{administrator, {in_group, Admins}},
                      {restricted, {'not', {in_group, Suspended}}}]}]),
    with_dn_lookup_env(
      fun() ->
              {ok, #auth_user{impl = ImplFun}} = Login(),
              ?assertEqual("uid=dave,ou=People,dc=example,dc=com",
                           (ImplFun())#impl.user_dn),
              ?assertEqual(0, meck:num_calls(eldap, search, '_'))
      end,
      [{other_bind, anon}, {dn_lookup_attribute, none}]).

nested_group_search_with_several_parents(_Config) ->
    Target = "cn=target,ou=groups,dc=example,dc=com",
    P1 = "cn=p1,ou=groups,dc=example,dc=com",
    P2 = "cn=p2,ou=groups,dc=example,dc=com",
    Referral = {ok, {referral, ["ldap://other"]}},
    User = test_user("cn=alice"),
    E = fun(Results, Q) ->
                mock_by_filter(Results),
                rabbit_auth_backend_ldap:evaluate(Q, [], User, self())
        end,
    Nested = {in_group_nested, Target},
    Parents = found([P1, P2]),
    with_dn_lookup_env(
      fun() ->
              ?assertEqual(true, E(#{"cn=alice" => Parents,
                                     P1 => {error, timeLimitExceeded},
                                     P2 => found([Target])}, Nested)),
              ?assertEqual({error, timeLimitExceeded},
                           E(#{"cn=alice" => Parents,
                               P1 => {error, timeLimitExceeded},
                               P2 => found([])}, Nested)),
              ?assertEqual({error, timeLimitExceeded},
                           E(#{"cn=alice" => Parents,
                               P1 => found([]),
                               P2 => {error, timeLimitExceeded}}, Nested)),
              ?assertEqual(false, E(#{"cn=alice" => Parents,
                                      P1 => found(["cn=alice"]),
                                      P2 => found([])}, Nested)),
              ?assertEqual(false, E(#{"cn=alice" => Parents,
                                      P1 => found([P1]),
                                      P2 => found([])}, Nested)),
              ?assertEqual({error, {referrals_not_supported, ["ldap://other"]}},
                           E(#{"cn=alice" => Referral}, Nested)),
              ?assertEqual({error, {referrals_not_supported, ["ldap://other"]}},
                           E(#{"cn=alice" => Referral}, {'not', Nested}))
      end,
      [{group_lookup_base, "ou=groups,dc=example,dc=com"}]).

query_operators_propagate_search_errors(_Config) ->
    G1 = "cn=g1,ou=groups,dc=example,dc=com",
    G2 = "cn=g2,ou=groups,dc=example,dc=com",
    User = test_user("cn=alice"),
    E = fun(Q) -> rabbit_auth_backend_ldap:evaluate(Q, [], User, self()) end,
    Admin = {error, adminLimitExceeded},
    Time = {error, timeLimitExceeded},
    Q1 = {in_group, G1},
    Q2 = {in_group, G2},
    with_dn_lookup_env(
      fun() ->
              mock_by_base(#{"cn=a" => found(["cn=a"]), "cn=b" => Time}),
              AttrA = {attribute, "cn=a", "description"},
              AttrB = {attribute, "cn=b", "description"},
              ?assertEqual(Time, E({equals, AttrA, AttrB})),
              ?assertEqual(Time, E({equals, AttrB, AttrA})),
              mock_by_base(#{"cn=a" => {error, noSuchObject},
                             "cn=b" => found([#eldap_entry{object_name = "cn=b",
                                                           attributes = [{"cn", ["b"]}]}])}),
              ?assertEqual({error, noSuchObject},
                           E({'not', {equals, AttrA, {string, "x"}}})),
              ?assertEqual(true, E({'not', {equals, AttrB, {string, "x"}}})),
              mock_by_base(#{G1 => Admin, G2 => Time}),
              ?assertEqual(Admin, E({'or', [Q1, Q2]})),
              ?assertEqual(Time, E({'or', [Q2, Q1]})),
              ?assertEqual(Admin, E({'or', [{constant, false}, Q1]})),
              ?assertEqual(Admin, E({'and', [Q1, Q2]})),
              ?assertEqual(Admin, E({'and', [Q1, {constant, false}]})),
              ?assertEqual(Admin, E({'not', {'or', [Q1, {constant, false}]}}))
      end).

aborted_match_is_an_error(_Config) ->
    E = fun(Q) -> rabbit_auth_backend_ldap:evaluate(Q, [], undefined, undefined) end,
    Long = lists:duplicate(60_000, $x),
    Match = {match, {string, "plant.control." ++ Long}, {string, "^plant\\..*\\.control"}},
    Multi = {match, {string, "plant.control." ++ Long}, ["^plant\\..*\\.control"]},
    [begin
         ?assertMatch({error, _}, E(Q)),
         ?assertMatch({error, _}, E({'not', Q})),
         ?assertMatch({error, _}, E({'not', {'or', [Q, {constant, false}]}})),
         ?assertMatch({error, _}, E({'not', {'and', [{constant, true}, Q]}}))
     end || Q <- [Match, Multi]],
    ?assertEqual(true, E({'not', {match, {string, "other"}, {string, "^plant"}}})),
    ?assertEqual(true, E({match, {string, "plant.line1.control"}, {string, "^plant\\..*\\.control"}})).

for_query_resolution(_Config) ->
    Args = [{username, <<"a|.*">>}, {resource, queue}, {name, <<"anything">>}],
    ExchangeArgs = lists:keyreplace(resource, 1, Args, {resource, exchange}),
    NoArgs = [{username, <<"alice">>}],
    NoClause = {for, [{resource, queue, {string, "x"}}]},
    Incomplete = {error, {for_query_incomplete}},
    E = fun(Q, A) -> rabbit_auth_backend_ldap:evaluate(Q, A, undefined, undefined) end,
    with_dn_lookup_env(
      fun() ->
              [begin
                   ?assertEqual(Incomplete, E(Q, ExchangeArgs)),
                   ?assertEqual(Incomplete, E({'not', Q}, ExchangeArgs)),
                   ?assertMatch({error, {args_do_not_contain, resource, _}}, E(Q, NoArgs)),
                   ?assertMatch({error, {args_do_not_contain, resource, _}},
                                E({'not', Q}, NoArgs))
               end || Q <- [{equals, NoClause, {string, "x"}},
                            {equals, {string, "x"}, NoClause},
                            {match, NoClause, {string, "^x"}},
                            {match, {string, "x"}, NoClause}]],
              Nested = {for, [{resource, queue,
                               {for, [{permission, read, {string, "^${username}-"}}]}}]},
              Match = fun(Name) ->
                              E({match, {string, "${name}"}, Nested},
                                lists:keystore(name, 1, [{permission, read} | Args],
                                               {name, Name}))
                      end,
              ?assertEqual(false, Match(<<"anything">>)),
              ?assertEqual(true, Match(<<"a|.*-q">>)),
              ?assertEqual(Incomplete,
                           E({match, {string, "${name}"}, Nested},
                             [{permission, write} | Args]))
      end).

authorisation_callbacks_deny_on_search_errors(_Config) ->
    Group = "cn=group,ou=groups,dc=example,dc=com",
    UserDN = "cn=alice,ou=People,dc=example,dc=com",
    User = test_user(UserDN),
    Resource = #resource{virtual_host = <<"/">>, kind = queue, name = <<"q">>},
    Denied = {error, ldap_evaluate_error},
    Overrides = [{other_bind, anon},
                 {group_lookup_base, "ou=groups,dc=example,dc=com"},
                 {vhost_access_query, {'not', {in_group_nested, Group}}},
                 {resource_access_query,
                  {'not', {equals, {attribute, "${user_dn}", "employeeType"},
                           {string, "contractor"}}}}],
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, _Args) -> {error, adminLimitExceeded} end),
              ?assertEqual(Denied,
                           rabbit_auth_backend_ldap:check_vhost_access(User, <<"/">>, #{})),
              ?assertEqual(Denied,
                           rabbit_auth_backend_ldap:check_resource_access(
                             User, Resource, read, #{}))
      end,
      Overrides),
    with_dn_lookup_env(
      fun() ->
              meck:expect(eldap, search,
                          fun(_LDAP, Args) ->
                                  case proplists:get_value(scope, Args) of
                                      undefined -> lookup_result(found([UserDN]), Args);
                                      _         -> {error, adminLimitExceeded}
                                  end
                          end),
              {ok, #auth_user{tags = Tags}} =
                  rabbit_auth_backend_ldap:user_login_authentication(
                    <<"alice">>, [{password, <<"password">>}]),
              ?assertEqual([], Tags)
      end,
      [{other_bind, anon},
       {group_lookup_base, "ou=groups,dc=example,dc=com"},
       {tag_queries, [{administrator, {'not', {in_group_nested, Group}}}]}]).

login_as(Username) ->
    meck:reset(eldap),
    rabbit_auth_backend_ldap:user_login_authentication(
      Username, [{password, <<"password">>}]).

test_user(UserDN) ->
    #auth_user{username = <<"alice">>,
               impl     = fun() -> #impl{user_dn = UserDN, password = <<"pw">>} end}.

found(DNs) ->
    {ok, {eldap_search_result, [#eldap_entry{object_name = DN} || DN <- DNs], [], []}}.

mock_dn_search(Lookup, Base) ->
    meck:expect(eldap, search,
                fun(_LDAP, Args) ->
                        case proplists:get_value(scope, Args) of
                            undefined -> lookup_result(Lookup, Args);
                            _         -> Base
                        end
                end).

lookup_result({ok, {eldap_search_result, Entries, Referrals, Controls}}, Args) ->
    {ok, {eldap_search_result,
          [E#eldap_entry{attributes = filter_attribute(Args)} || E <- Entries],
          Referrals, Controls}};
lookup_result(Result, _Args) ->
    Result.

filter_attribute(Args) ->
    {equalityMatch, {'AttributeValueAssertion', Attr, Value}} =
        proplists:get_value(filter, Args),
    [{Attr, [Value]}].

mock_by_filter(Results) ->
    meck:expect(eldap, search,
                fun(_LDAP, Args) -> maps:get(filter_value(Args), Results) end).

mock_by_base(Results) ->
    meck:expect(eldap, search,
                fun(_LDAP, Args) ->
                        maps:get(proplists:get_value(base, Args), Results)
                end).

filter_value(Args) ->
    {equalityMatch, {'AttributeValueAssertion', _, Value}} =
        proplists:get_value(filter, Args),
    Value.

search_args() ->
    [Args || {_Pid, {eldap, search, [_LDAP, Args]}, _Result} <- meck:history(eldap)].

with_dn_lookup_env(Fun) ->
    with_dn_lookup_env(Fun, []).

with_dn_lookup_env(Fun, Overrides) ->
    Env = Overrides ++
          [{servers, ["localhost"]}, {port, 389}, {idle_timeout, infinity},
           {anon_auth, true}, {timeout, 5000}, {use_ssl, false},
           {other_bind, as_user},
           {user_dn_pattern, "uid=${username},ou=People,dc=example,dc=com"},
           {user_bind_pattern, none},
           {dn_lookup_attribute, "uid"},
           {dn_lookup_base, "ou=People,dc=example,dc=com"},
           {dn_lookup_bind, anon},
           {tag_queries, []}],
    Prev = [{K, application:get_env(rabbitmq_auth_backend_ldap, K)} || {K, _} <- Env],
    put(worker_pool_worker, true),
    try
        [ok = application:set_env(rabbitmq_auth_backend_ldap, K, V) ||
            {K, V} <- lists:reverse(Env)],
        with_mocked_eldap(Fun)
    after
        erase(worker_pool_worker),
        [restore_env(K, V) || {K, V} <- Prev]
    end.

with_mocked_eldap(Fun) ->
    PrevStartTls = application:get_env(rabbitmq_auth_backend_ldap, use_starttls),
    PrevLog = application:get_env(rabbitmq_auth_backend_ldap, log),
    try
        ok = application:set_env(rabbitmq_auth_backend_ldap, log, false),
        ok = application:set_env(rabbitmq_auth_backend_ldap, use_starttls, false),
        ok = meck:new(eldap, [unstick, passthrough]),
        meck:expect(eldap, open,
                    fun(_Servers, _Opts) ->
                            Conn = spawn(fun() -> receive stop -> ok end end),
                            put(fake_conns, [Conn | fake_conns()]),
                            {ok, Conn}
                    end),
        meck:expect(eldap, simple_bind, fun(_LDAP, _DN, _PW) -> ok end),
        meck:expect(eldap, close, fun(_LDAP) -> ok end),
        Fun()
    after
        try meck:unload(eldap) catch _:_ -> ok end,
        [exit(Conn, kill) || Conn <- fake_conns()],
        [erase(Key) || {Key, _} <- get(), is_mocked_eldap_key(Key)],
        restore_env(use_starttls, PrevStartTls),
        restore_env(log, PrevLog)
    end,
    ok.

is_mocked_eldap_key({late, _}) -> true;
is_mocked_eldap_key(Key) ->
    lists:member(Key, [ldap_conns, failed_on, fake_conns, searches, b_searches, timed_out]).

fake_conns() ->
    case get(fake_conns) of
        undefined -> [];
        Conns     -> Conns
    end.

restore_env(Key, {ok, V}) -> application:set_env(rabbitmq_auth_backend_ldap, Key, V);
restore_env(Key, undefined) -> application:unset_env(rabbitmq_auth_backend_ldap, Key).

ad_fill(_Config) ->
    F = fun(Fmt, Args, Res) ->
                ?assertEqual(Res, rabbit_auth_backend_ldap_util:fill(Fmt, Args))
        end,

    U0 = <<"ADDomain\\ADUser">>,
    A0 = rabbit_auth_backend_ldap_util:get_active_directory_args(U0),
    F("x-${ad_domain}-x-${ad_user}-x", A0, "x-ADDomain-x-ADUser-x"),

    U1 = <<"ADDomain\\ADUser\\Extra">>,
    A1 = rabbit_auth_backend_ldap_util:get_active_directory_args(U1),
    F("x-${ad_domain}-x-${ad_user}-x", A1, "x-ADDomain-x-ADUser\\Extra-x"),
    ok.

user_dn_pattern_gh_7161(_Config) ->
    ok = application:load(rabbitmq_auth_backend_ldap),
    {ok, UserDnPattern} = application:get_env(rabbitmq_auth_backend_ldap, user_dn_pattern),
    ?assertEqual("${username}", UserDnPattern).

%% Only an absent password or `none` (EXTERNAL) is a passwordless login.
missing_password_is_not_a_passwordless_login(_Config) ->
    [?assertMatch({refused, _, [<<"bob">>]},
                  rabbit_auth_backend_ldap:user_login_authentication(
                    <<"bob">>, [{password, Password}, {vhost, <<"/">>}]))
     || Password <- [undefined, <<>>, ""]],
    [?assertMatch({refused, _, [<<"bob">>]},
                  rabbit_auth_backend_ldap:user_login_authentication(
                    <<"bob">>, [{Key, fun() -> {impl, undefined, undefined} end}]))
     || Key <- [rabbit_auth_backend_ldap, rabbit_auth_backend_cache]],
    ok.

utf8_list_to_string(StrangeList) ->
  unicode:characters_to_list(list_to_binary(StrangeList)).

heuristic_encoding_bin(Bin) when is_binary(Bin) ->
    case unicode:characters_to_binary(Bin,utf8,utf8) of
	Bin ->
	    utf8;
	_ ->
	    latin1
    end.

format_different_types_of_ldap_attribute_values(_Config) ->
    AsciiOnlyAttr = [50,56,48,48,48,45],
    ?assertEqual("28000-", rabbit_auth_backend_ldap:format_multi_attr("28000-")),
    ?assertEqual("28000-", rabbit_auth_backend_ldap:format_multi_attr(AsciiOnlyAttr)),

    NonAsciiAttr = [50,56,48,48,48,45,195,159],
    ?assertEqual("28000-ß", rabbit_auth_backend_ldap:format_multi_attr(NonAsciiAttr)),

    ?assertEqual("one; 28000-ß; two; ", rabbit_auth_backend_ldap:format_multi_attr(["one", NonAsciiAttr, "two"])),
    ok.

%% `?RMQLOG_DOMAIN_LDAP` log even routing
ldap_log_domain_routing(_Config) ->
    HandlerId = ldap_log_capture,
    Ref = make_ref(),
    HandlerCfg = #{config => #{pid => self(), ref => Ref},
                   filter_default => stop,
                   filters => [{ldap_domain,
                                {fun logger_filters:domain/2,
                                 {log, sub, ?RMQLOG_DOMAIN_LDAP}}}],
                   level => all},
    ok = logger:add_handler(HandlerId, ?MODULE, HandlerCfg),
    try
        %% `notice` is higher than the default primary logger level used by CT;
        %% thherefore `info` and `debug` messages  would be dropped before reaching any handler
        logger:log(notice, "ldap-domain event ~tp", [Ref],
                   #{domain => ?RMQLOG_DOMAIN_LDAP}),
        logger:log(notice, "other-domain event ~tp", [Ref],
                   #{domain => [rabbitmq, somewhere_else]}),
        logger:log(notice, "no-domain event ~tp", [Ref], #{}),
        receive
            {Ref, Event} ->
                ?assertMatch(#{meta := #{domain := [rabbitmq, ldap]}}, Event)
        after 5000 ->
            ct:fail("LDAP-domain event was not captured by the test handler")
        end,
        receive
            {Ref, Unexpected} -> ct:fail({non_ldap_event_leaked, Unexpected})
        after 200 ->
            ok
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

%% Verifies that every `?LOG_*` call site in the LDAP plugin sources passes the
%% LDAP domain in its metadata
ldap_log_callsites_carry_domain(_Config) ->
    SrcDir = filename:join(code:lib_dir(rabbitmq_auth_backend_ldap), "src"),
    Files = ["rabbit_auth_backend_ldap.erl",
             "rabbit_auth_backend_ldap_app.erl"],
    [check_log_callsite_invariant(filename:join(SrcDir, F)) || F <- Files],
    ok.

check_log_callsite_invariant(Path) ->
    {ok, Bin} = file:read_file(Path),
    LogCalls = count_substr(<<"?LOG_">>, Bin),
    Domains  = count_substr(<<"RMQLOG_DOMAIN_LDAP">>, Bin),
    ?assertEqual(LogCalls, Domains,
                 lists:flatten(io_lib:format(
                   "~ts: ~b ?LOG_ macro callsites but ~b RMQLOG_DOMAIN_LDAP "
                   "references; every callsite must pass the LDAP domain",
                   [Path, LogCalls, Domains]))).

count_substr(Needle, Haystack) ->
    length(binary:matches(Haystack, Needle)).

%% Used by `ldap_log_domain_routing/1`
log(LogEvent, #{config := #{pid := Pid, ref := Ref}}) ->
    Pid ! {Ref, LogEvent},
    ok.
