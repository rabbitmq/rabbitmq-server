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
        topic_read_scope_with_a_wildcard_word_in_a_variable
    ].

resource(VHost) ->
    #resource{virtual_host = VHost}.

expand(Token, VHost, Syntax) ->
    rabbit_auth_backend_oauth2:get_expanded_scopes(Token, resource(VHost), Syntax).

wildcard_substitution_is_unchanged(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    ?assertEqual([<<"read:foo/q">>], expand(Token, <<"foo">>, wildcard)),
    ?assertEqual([<<"read:foo.bar/q">>], expand(Token, <<"foo.bar">>, wildcard)).

wildcard_substitution_percent_encodes_metacharacters(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/{custom_claim}">>],
              <<"custom_claim">> => <<"b*b/%62">>},
    ?assertEqual([<<"read:%2F/b%2Ab%2F%2562">>], expand(Token, <<"/">>, wildcard)).

crafted_claim_cannot_broaden_wildcard_scope(_Config) ->
    Bobs = #resource{virtual_host = <<"vh">>, kind = queue, name = <<"q-bob">>},
    [begin
         Token = #{<<"scope">> => [<<"read:vh/q-{custom_claim}">>],
                   <<"custom_claim">> => Claim},
         Own = Bobs#resource{name = <<"q-", Claim/binary>>},
         [Expanded] = expand(Token, <<"vh">>, wildcard),
         ?assertEqual(true, rabbit_oauth2_scope:resource_access(
             Own, read, [Expanded], wildcard)),
         ?assertEqual(false, rabbit_oauth2_scope:resource_access(
             Bobs, read, [Expanded], wildcard))
     end || Claim <- [<<"*">>, <<"b*">>, <<"%62ob">>, <<"bob/x">>]].

crafted_claim_cannot_broaden_wildcard_vhost_scope(_Config) ->
    Token = #{<<"scope">> => [<<"read:{custom_claim}/*">>],
              <<"custom_claim">> => <<"*">>},
    [Expanded] = expand(Token, <<"vh">>, wildcard),
    ?assertEqual(true, rabbit_oauth2_scope:vhost_access(
        <<"*">>, [Expanded], wildcard)),
    ?assertEqual(false, rabbit_oauth2_scope:vhost_access(
        <<"vh">>, [Expanded], wildcard)).

slash_in_substituted_value_cannot_add_a_scope_segment(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/q-{custom_claim}">>],
              <<"custom_claim">> => <<"bob/x">>},
    [begin
         [Expanded] = expand(Token, <<"vh">>, Syntax),
         ?assertEqual(true, rabbit_oauth2_scope:resource_access(
             #resource{virtual_host = <<"vh">>, kind = queue, name = <<"q-bob/x">>},
             read, [Expanded], Syntax)),
         ?assertEqual(false, rabbit_oauth2_scope:resource_access(
             #resource{virtual_host = <<"vh">>, kind = queue, name = <<"q-bob">>},
             read, [Expanded], Syntax))
     end || Syntax <- [wildcard, regex]].

vhost_with_a_slash_matches_self(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    [begin
         [Expanded] = expand(Token, <<"/">>, Syntax),
         ?assertEqual(true, rabbit_oauth2_scope:vhost_access(
             <<"/">>, [Expanded], Syntax))
     end || Syntax <- [wildcard, regex]].

regex_substitution_escapes_vhost_metacharacters(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    ?assertEqual([<<"read:foo\\.bar/q">>], expand(Token, <<"foo.bar">>, regex)),
    ?assertEqual([<<"read:\\(\\.\\*\\)/q">>], expand(Token, <<"(.*)">>, regex)).

regex_substitution_escapes_claim_metacharacters(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{custom_claim}">>],
              <<"custom_claim">> => <<".*">>},
    ?assertEqual([<<"read:vh/\\.\\*">>], expand(Token, <<"vh">>, regex)).

crafted_vhost_cannot_broaden_regex_scope(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    [Expanded] = expand(Token, <<"(.*)">>, regex),
    ?assertEqual(true, rabbit_oauth2_scope:vhost_access(
        <<"(.*)">>, [Expanded], regex)),
    ?assertEqual(false, rabbit_oauth2_scope:vhost_access(
        <<"some-other-vhost">>, [Expanded], regex)).

crafted_claim_cannot_broaden_regex_scope(_Config) ->
    Token = #{<<"scope">> => [<<"read:vh/{custom_claim}">>],
              <<"custom_claim">> => <<".*">>},
    [Expanded] = expand(Token, <<"vh">>, regex),
    ?assertEqual(true, rabbit_oauth2_scope:resource_access(
        #resource{virtual_host = <<"vh">>, kind = queue, name = <<".*">>},
        read, [Expanded], regex)),
    ?assertEqual(false, rabbit_oauth2_scope:resource_access(
        #resource{virtual_host = <<"vh">>, kind = queue, name = <<"any-other-queue">>},
        read, [Expanded], regex)).

backslash_in_substituted_value_is_escaped(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    ?assertEqual([<<"read:foo\\\\bar/q">>], expand(Token, <<"foo\\bar">>, regex)).

slash_in_substituted_value_is_escaped(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    ?assertEqual([<<"read:foo\\x2Fbar/q">>], expand(Token, <<"foo/bar">>, regex)).

multiple_variables_in_one_scope_are_each_escaped(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/{custom_claim}">>],
              <<"custom_claim">> => <<"q.+">>},
    ?assertEqual([<<"read:foo\\.bar/q\\.\\+">>],
        expand(Token, <<"foo.bar">>, regex)).

literal_pattern_text_is_not_escaped(_Config) ->
    Token = #{<<"scope">> => [<<"read:[a-z]+/{vhost}-q">>]},
    ?assertEqual([<<"read:[a-z]+/foo\\.bar-q">>],
        expand(Token, <<"foo.bar">>, regex)).

substituted_value_matches_self_under_regex(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    Hostile = <<"a.b*c+d?e^f$g|h(i)j[k]l{m}n\\o-p">>,
    [Expanded] = expand(Token, Hostile, regex),
    ?assertEqual(true, rabbit_oauth2_scope:vhost_access(
        Hostile, [Expanded], regex)).

hyphen_in_substituted_value_is_escaped(_Config) ->
    Token = #{<<"scope">> => [<<"read:{vhost}/q">>]},
    ?assertEqual([<<"read:a\\-z/q">>], expand(Token, <<"a-z">>, regex)).

%% A template that wraps the substitution inside a character class
%% must not let the substituted value form a range (e.g. "a-z").
crafted_value_cannot_form_range_inside_char_class(_Config) ->
    Token = #{<<"scope">> => [<<"read:[{custom_claim}]/q">>],
              <<"custom_claim">> => <<"a-z">>},
    [Expanded] = expand(Token, <<"vh">>, regex),
    ?assertEqual(false, rabbit_oauth2_scope:vhost_access(
        <<"q">>, [Expanded], regex)),
    ?assertEqual(false, rabbit_oauth2_scope:vhost_access(
        <<"m">>, [Expanded], regex)).

topic_read_scope_with_a_wildcard_word_in_a_variable(_Config) ->
    [begin
         Access = fun(UserName, Permission, Key) ->
                          topic_access(Syntax, Scope, UserName, Permission, Key)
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
         ?assertEqual(false, Access(<<"*">>, write, <<"chat.bob.inbox">>))
     end || {Syntax, Scope} <-
                [{wildcard, <<"*/amq.topic/chat.{user_name}.*">>},
                 {regex, <<".*/amq\\.topic/chat\\.{user_name}\\..*">>}]].

topic_access(Syntax, Scope, UserName, Permission, Key) ->
    Token = #{<<"exp">> => os:system_time(seconds) + 60,
              <<"x-rmq-scope-pattern-syntax">> => Syntax,
              <<"user_name">> => UserName,
              <<"scope">> => [<<"read:", Scope/binary>>,
                              <<"write:", Scope/binary>>]},
    rabbit_auth_backend_oauth2:check_topic_access(
      #auth_user{username = UserName, impl = fun() -> Token end},
      #resource{virtual_host = <<"vh">>, kind = topic, name = <<"amq.topic">>},
      Permission, #{routing_key => Key}).
