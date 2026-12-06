%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_exchange_type_headers_regex).
-include_lib("rabbit_common/include/rabbit.hrl").

-behaviour(rabbit_exchange_type).

-export([description/0, serialise_events/0, route/2, route/3]).
-export([validate/1, validate_binding/2,
         create/2, delete/2, policy_changed/2, add_binding/3,
         remove_bindings/3, assert_args_equivalence/2]).
-export([info/1, info/2]).

-rabbit_boot_step({?MODULE,
                   [{description, "exchange type x-headers-regex"},
                    {mfa,         {rabbit_registry, register,
                                   [exchange, <<"x-headers-regex">>, ?MODULE]}},
                    {requires,    rabbit_registry},
                    {enables,     kernel_ready}]}).

-define(MAX_PATTERN_SIZE, 512).
%% Patterns come from clients, so backtracking is bounded.
-define(MATCH_LIMITS, [{match_limit, 100000}, {match_limit_recursion, 10000}]).
-define(MAX_CACHED_PATTERNS, 1024).

info(_X) -> [].
info(_X, _) -> [].

description() ->
    [{description, <<"Headers exchange with regular expression binding values">>}].

serialise_events() -> false.

route(X, Msg) ->
    route(X, Msg, #{}).

route(#exchange{name = Name}, Msg, _Opts) ->
    Headers = mc:routing_headers(Msg, [x_headers]),
    rabbit_router:match_bindings(
      Name, fun(#binding{args = Args}) ->
                    case rabbit_misc:table_lookup(Args, <<"x-match">>) of
                        {longstr, <<"any">>} ->
                            match_any(Args, Headers, fun match/2);
                        {longstr, <<"any-with-x">>} ->
                            match_any(Args, Headers, fun match_x/2);
                        {longstr, <<"all-with-x">>} ->
                            match_all(Args, Headers, fun match_x/2);
                        _ ->
                            match_all(Args, Headers, fun match/2)
                    end
            end).

match_x({<<"x-match">>, _, _}, _M) ->
    skip;
match_x(Arg, M) ->
    match_value(Arg, M).

match({<<"x-", _/binary>>, _, _}, _M) ->
    skip;
match(Arg, M) ->
    match_value(Arg, M).

match_value({K, void, _}, M) ->
    maps:is_key(K, M);
match_value({K, longstr, Pattern}, M) ->
    case maps:find(K, M) of
        {ok, Value} -> regex_match(Pattern, to_binary(Value));
        error       -> false
    end;
match_value({K, _, V}, M) ->
    maps:get(K, M, undefined) =:= V.

match_all([], _, _Fun) ->
    true;
match_all([Arg | Rem], M, Fun) ->
    case Fun(Arg, M) of
        false -> false;
        _     -> match_all(Rem, M, Fun)
    end.

match_any([], _, _Fun) ->
    false;
match_any([Arg | Rem], M, Fun) ->
    case Fun(Arg, M) of
        true -> true;
        _    -> match_any(Rem, M, Fun)
    end.

regex_match(_Pattern, undefined) ->
    false;
regex_match(Pattern, Subject) ->
    case compiled(Pattern) of
        {ok, MP} ->
            re:run(Subject, MP, [{capture, none} | ?MATCH_LIMITS]) =:= match;
        error ->
            false
    end.

%% Compiled patterns are cached in the dictionary of the routing process.
compiled(Pattern) ->
    Key = {?MODULE, Pattern},
    case get(Key) of
        undefined ->
            Result = case re:compile(Pattern, [unicode]) of
                         {ok, MP} -> {ok, MP};
                         {error, _} -> error
                     end,
            maybe_clear_cache(),
            put(Key, Result),
            Result;
        Cached ->
            Cached
    end.

maybe_clear_cache() ->
    case [K || {{?MODULE, _} = K, _} <- get()] of
        Keys when length(Keys) >= ?MAX_CACHED_PATTERNS ->
            lists:foreach(fun erase/1, Keys);
        _ ->
            ok
    end.

to_binary(V) when is_binary(V)  -> V;
to_binary(V) when is_integer(V) -> integer_to_binary(V);
to_binary(V) when is_float(V)   -> float_to_binary(V, [short]);
to_binary(V) when is_boolean(V) -> atom_to_binary(V);
to_binary(_)                    -> undefined.

validate_binding(_X, #binding{args = Args}) ->
    case rabbit_misc:table_lookup(Args, <<"x-match">>) of
        {longstr, <<"all">>} -> validate_patterns(Args, fun match/2);
        {longstr, <<"any">>} -> validate_patterns(Args, fun match/2);
        {longstr, <<"all-with-x">>} -> validate_patterns(Args, fun match_x/2);
        {longstr, <<"any-with-x">>} -> validate_patterns(Args, fun match_x/2);
        {longstr, Other} ->
            {error, {binding_invalid,
                     "Invalid x-match field value ~ts; "
                     "expected all, any, all-with-x, or any-with-x",
                     [rabbit_misc:format_term(Other)]}};
        {Type, Other} ->
            {error, {binding_invalid,
                     "Invalid x-match field type ~ts (value ~ts); "
                     "expected longstr",
                     [rabbit_misc:format_term(Type),
                      rabbit_misc:format_term(Other)]}};
        undefined -> validate_patterns(Args, fun match/2)
    end.

validate_patterns(Args, MatchFun) ->
    Patterns = [{K, P} || {K, longstr, P} = Arg <- Args,
                          MatchFun(Arg, #{}) =/= skip],
    validate_each_pattern(Patterns).

validate_each_pattern([]) ->
    ok;
validate_each_pattern([{K, Pattern} | _]) when byte_size(Pattern) > ?MAX_PATTERN_SIZE ->
    {error, {binding_invalid,
             "Regular expression for header ~ts is larger than ~b bytes",
             [K, ?MAX_PATTERN_SIZE]}};
validate_each_pattern([{K, Pattern} | Rest]) ->
    case re:compile(Pattern, [unicode]) of
        {ok, _} ->
            validate_each_pattern(Rest);
        {error, {Reason, Position}} ->
            {error, {binding_invalid,
                     "Invalid regular expression for header ~ts: ~ts at position ~b",
                     [K, Reason, Position]}}
    end.

validate(_X) -> ok.
create(_Serial, _X) -> ok.
delete(_Serial, _X) -> ok.
policy_changed(_X1, _X2) -> ok.
add_binding(_Serial, _X, _B) -> ok.
remove_bindings(_Serial, _X, _Bs) -> ok.
assert_args_equivalence(X, Args) ->
    rabbit_exchange:assert_args_equivalence(X, Args).
