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
        topic_read_scope_with_a_wildcard_word_in_a_variable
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

topic_access(Scope, UserName, Permission, Key) ->
    Token = #{<<"exp">> => os:system_time(seconds) + 60,
              <<"user_name">> => UserName,
              <<"scope">> => [<<"read:", Scope/binary>>,
                              <<"write:", Scope/binary>>]},
    rabbit_auth_backend_oauth2:check_topic_access(
      #auth_user{username = UserName, impl = fun() -> Token end},
      #resource{virtual_host = <<"vh">>, kind = topic, name = <<"amq.topic">>},
      Permission, #{routing_key => Key}).
