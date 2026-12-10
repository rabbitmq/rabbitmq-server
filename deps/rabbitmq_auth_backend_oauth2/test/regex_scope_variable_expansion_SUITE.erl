%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(regex_scope_variable_expansion_SUITE).

-compile(export_all).

-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("eunit/include/eunit.hrl").

all() ->
    [
        wildcard_substitution_is_unchanged,
        wildcard_substitution_percent_encodes_metacharacters,
        crafted_claim_cannot_broaden_wildcard_scope,
        crafted_claim_cannot_broaden_wildcard_vhost_scope,
        slash_in_substituted_value_cannot_add_a_scope_segment,
        vhost_with_a_slash_matches_self,
<<<<<<< HEAD
        topic_read_scope_with_a_wildcard_word_in_a_variable
=======
        regex_substitution_escapes_vhost_metacharacters,
        regex_substitution_escapes_claim_metacharacters,
        crafted_vhost_cannot_broaden_regex_scope,
        crafted_claim_cannot_broaden_regex_scope,
        backslash_in_substituted_value_is_escaped,
        slash_in_substituted_value_is_escaped,
        multiple_variables_in_one_scope_are_each_escaped,
        literal_pattern_text_is_not_escaped,
        substituted_value_matches_self_under_regex,
        hyphen_in_substituted_value_is_escaped,
        crafted_value_cannot_form_range_inside_char_class,
        topic_read_scope_with_a_wildcard_word_in_a_variable,
        regex_scope_with_a_braced_quantifier_is_kept,
        regex_scope_with_other_quantifiers_is_kept,
        wildcard_scope_with_a_numeric_name_is_unchanged,
        regex_scope_with_a_list_claim_grants_nothing,
        regex_scope_with_an_unknown_variable_does_not_affect_other_scopes,
        regex_topic_scope_keeps_a_braced_quantifier,
        regex_topic_scope_with_an_unknown_variable_grants_nothing,
        regex_scope_with_an_unclosed_variable_grants_nothing,
        wildcard_scope_with_an_unclosed_variable_is_unchanged,
        regex_scope_keeps_braces_that_hold_no_name,
        regex_scope_with_a_brace_that_is_not_a_quantifier_grants_nothing,
        regex_scope_resolves_a_claim_with_a_colon_in_its_name,
        regex_scope_variable_names_may_contain_digits_and_hyphens,
        regex_scope_with_an_unknown_variable_grants_nothing,
        regex_scope_with_a_non_string_claim_grants_nothing,
        regex_scope_with_known_variables_still_resolves,
        wildcard_scope_with_an_unknown_variable_is_unchanged
>>>>>>> 5586685 (OAuth 2: keep quantifier braces in regex scopes)
    ].

resource(VHost) ->
    #resource{virtual_host = VHost}.

expand(Token, VHost) ->
    rabbit_auth_backend_oauth2:get_expanded_scopes(Token, resource(VHost)).

wildcard_substitution_is_unchanged(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    ?assertEqual([<<"read:foo/q">>], expand(Token, <<"foo">>)),
    ?assertEqual([<<"read:foo.bar/q">>], expand(Token, <<"foo.bar">>)).

wildcard_substitution_percent_encodes_metacharacters(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/{custom_claim}">>],
              <<"custom_claim">> => <<"b*b/%62">>},
    ?assertEqual([<<"read:%2F/b%2Ab%2F%2562">>], expand(Token, <<"/">>)).

crafted_claim_cannot_broaden_wildcard_scope(_Config) ->
    Bobs = #resource{virtual_host = <<"vh">>, kind = queue, name = <<"q-bob">>},
    [begin
         Token = #{<<"scope">> => [<<"read:vh/q-{custom_claim}">>],
                   <<"custom_claim">> => Claim},
         Own = Bobs#resource{name = <<"q-", Claim/binary>>},
         [Expanded] = expand(Token, <<"vh">>),
         ?assertEqual(true, rabbit_oauth2_scope:resource_access(
             Own, read, [Expanded])),
         ?assertEqual(false, rabbit_oauth2_scope:resource_access(
             Bobs, read, [Expanded]))
     end || Claim <- [<<"*">>, <<"b*">>, <<"%62ob">>, <<"bob/x">>]].

crafted_claim_cannot_broaden_wildcard_vhost_scope(_Config) ->
    Token = #{<<"scope">> => [<<"read:{custom_claim}/*">>],
              <<"custom_claim">> => <<"*">>},
    [Expanded] = expand(Token, <<"vh">>),
    ?assertEqual(true, rabbit_oauth2_scope:vhost_access(
        <<"*">>, [Expanded])),
    ?assertEqual(false, rabbit_oauth2_scope:vhost_access(
        <<"vh">>, [Expanded])).

slash_in_substituted_value_cannot_add_a_scope_segment(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/q-{custom_claim}">>],
              <<"custom_claim">> => <<"bob/x">>},
    [Expanded] = expand(Token, <<"vh">>),
    ?assertEqual(true, rabbit_oauth2_scope:resource_access(
        #resource{virtual_host = <<"vh">>, kind = queue, name = <<"q-bob/x">>},
        read, [Expanded])),
    ?assertEqual(false, rabbit_oauth2_scope:resource_access(
        #resource{virtual_host = <<"vh">>, kind = queue, name = <<"q-bob">>},
        read, [Expanded])).

vhost_with_a_slash_matches_self(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    [Expanded] = expand(Token, <<"/">>),
    ?assertEqual(true, rabbit_oauth2_scope:vhost_access(<<"/">>, [Expanded])).

topic_read_scope_with_a_wildcard_word_in_a_variable(_Config) ->
    Scope = <<"*/amq.topic/chat.{user_name}.*">>,
    Access = fun(UserName, Permission, Key) ->
                     topic_access(Scope, UserName, Permission, Key)
             end,
    ?assertEqual(true,  Access(<<"bob">>, read, <<"chat.bob.inbox">>)),
    ?assertEqual(true,  Access(<<"bob">>, read, <<"chat.bob.#">>)),
    ?assertEqual(true,  Access(<<"a.b">>, read, <<"chat.a.b.inbox">>)),
    ?assertEqual(true,  Access(<<"b*b">>, read, <<"chat.b*b.inbox">>)),
    ?assertEqual(false, Access(<<"bob">>, read, <<"chat.*.inbox">>)),
    ?assertEqual(false, Access(<<"*">>, read, <<"chat.*.inbox">>)),
    ?assertEqual(false, Access(<<"#">>, read, <<"chat.#.inbox">>)),
    ?assertEqual(false, Access(<<"a.*">>, read, <<"chat.a.*.inbox">>)),
    ?assertEqual(true,  Access(<<"*">>, write, <<"chat.*.inbox">>)),
    ?assertEqual(false, Access(<<"*">>, write, <<"chat.bob.inbox">>)).

<<<<<<< HEAD
topic_access(Scope, UserName, Permission, Key) ->
=======
regex_scope_with_a_braced_quantifier_is_kept(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/(?!customer-[0-9]{4}).*">>]},
    Expanded = expand(Token, <<"vh">>, regex),
    ?assertEqual([<<"read:vh/(?!customer-[0-9]{4}).*">>], Expanded),
    Access = fun(Name) ->
                 rabbit_oauth2_scope:resource_access(
                   #resource{virtual_host = <<"vh">>, kind = queue, name = Name},
                   read, Expanded, regex)
             end,
    ?assertEqual(false, Access(<<"customer-1234">>)),
    ?assertEqual(true, Access(<<"customer-4">>)),
    ?assertEqual(true, Access(<<"orders">>)).

regex_scope_with_other_quantifiers_is_kept(_Config) ->
    [begin
         Scope = <<"read:vh/", Quantifier/binary>>,
         ?assertEqual([Scope], expand(#{<<"scope">> => [Scope]}, <<"vh">>, regex))
     end || Quantifier <- [<<"a{2,5}">>, <<"a{,3}">>, <<"a{2,}">>, <<"[a-z]{4}">>, <<"q-{}">>]].

wildcard_scope_with_a_numeric_name_is_unchanged(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/q-{4}">>]},
    ?assertEqual([<<"read:vh/q-4">>], expand(Token, <<"vh">>, wildcard)).

regex_scope_with_a_list_claim_grants_nothing(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{custom_claim}">>],
              <<"custom_claim">> => [<<"a">>]},
    ?assertEqual([<<>>], expand(Token, <<"vh">>, regex)).

regex_scope_with_an_unknown_variable_does_not_affect_other_scopes(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{missing}">>, <<"read:{vhost}/q-{custom_claim}">>],
              <<"custom_claim">> => <<"bob">>},
    ?assertEqual([<<>>, <<"read:vh/q-bob">>], expand(Token, <<"vh">>, regex)).

regex_topic_scope_keeps_a_braced_quantifier(_Config) ->
    Scope = <<"vh/amq\\.topic/chat\\.(?!b{1}).*">>,
    [begin
         ?assertEqual(false, topic_access(regex, Scope, <<"bob">>, Permission, <<"chat.bob.inbox">>)),
         ?assertEqual(true, topic_access(regex, Scope, <<"bob">>, Permission, <<"chat.alice.inbox">>))
     end || Permission <- [read, write]].

regex_topic_scope_with_an_unknown_variable_grants_nothing(_Config) ->
    Scope = <<"vh/amq\\.topic/chat\\.{missing}\\..*">>,
    [?assertEqual(false, topic_access(regex, Scope, <<"bob">>, Permission, <<"chat.bob.inbox">>))
     || Permission <- [read, write]].

regex_scope_with_an_unclosed_variable_grants_nothing(_Config) ->
    [begin
         Token = #{<<"scope">> => [<<"read:vh/q-", Tail/binary>>],
                   <<"custom_claim">> => <<"bob">>},
         ?assertEqual([<<>>], expand(Token, <<"vh">>, regex))
     end || Tail <- [<<"{vhost">>, <<"{custom_claim">>, <<"{">>]].

wildcard_scope_with_an_unclosed_variable_is_unchanged(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/q-{vhost">>, <<"read:vh/q-{">>]},
    ?assertEqual([<<"read:vh/q-vh">>, <<"read:vh/q-">>], expand(Token, <<"vh">>, wildcard)).

regex_scope_keeps_braces_that_hold_no_name(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/a{4">>, <<"read:vh/{{vhost}}">>, <<"read:vh/{.*}">>]},
    ?assertEqual([<<"read:vh/a{4">>, <<"read:vh/{vh}">>, <<"read:vh/{.*}">>],
                 expand(Token, <<"vh">>, regex)).

regex_scope_with_a_brace_that_is_not_a_quantifier_grants_nothing(_Config) ->
    [begin
         Token = #{<<"scope">> => [<<"read:vh/", Scope/binary>>]},
         ?assertEqual([<<>>], expand(Token, <<"vh">>, regex))
     end || Scope <- [<<"\\p{Lu}">>, <<"\\x{ff}">>, <<"{x:y}">>]].

regex_scope_resolves_a_claim_with_a_colon_in_its_name(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{custom:tenant}-q">>],
              <<"custom:tenant">> => <<"acme">>},
    ?assertEqual([<<"read:vh/acme-q">>], expand(Token, <<"vh">>, regex)),
    ?assertEqual([<<>>], expand(maps:remove(<<"custom:tenant">>, Token), <<"vh">>, regex)).

regex_scope_variable_names_may_contain_digits_and_hyphens(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{claim-1}-{_claim2}">>],
              <<"claim-1">> => <<"a">>,
              <<"_claim2">> => <<"b">>},
    ?assertEqual([<<"read:vh/a-b">>], expand(Token, <<"vh">>, regex)).

regex_scope_with_an_unknown_variable_grants_nothing(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{missing}">>]},
    ?assertEqual([<<>>], expand(Token, <<"vh">>, regex)).

regex_scope_with_a_non_string_claim_grants_nothing(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{custom_claim}">>],
              <<"custom_claim">> => 42},
    ?assertEqual([<<>>], expand(Token, <<"vh">>, regex)).

regex_scope_with_known_variables_still_resolves(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q-{custom_claim}">>],
              <<"custom_claim">> => <<"bob">>},
    ?assertEqual([<<"read:vh/q-bob">>], expand(Token, <<"vh">>, regex)).

wildcard_scope_with_an_unknown_variable_is_unchanged(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/q-{missing}">>]},
    ?assertEqual([<<"read:vh/q-missing">>], expand(Token, <<"vh">>, wildcard)).

topic_access(Syntax, Scope, UserName, Permission, Key) ->
>>>>>>> 5586685 (OAuth 2: keep quantifier braces in regex scopes)
    Token = #{<<"exp">> => os:system_time(seconds) + 60,
              <<"user_name">> => UserName,
              <<"scope">> => [<<"read:", Scope/binary>>,
                              <<"write:", Scope/binary>>]},
    rabbit_auth_backend_oauth2:check_topic_access(
      #auth_user{username = UserName, impl = fun() -> Token end},
      #resource{virtual_host = <<"vh">>, kind = topic, name = <<"amq.topic">>},
      Permission, #{routing_key => Key}).
