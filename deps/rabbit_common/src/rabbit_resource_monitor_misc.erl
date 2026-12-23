%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%


-module(rabbit_resource_monitor_misc).

-export([parse_information_unit/1]).

-spec parse_information_unit(integer() | string() | binary()) ->
          {ok, non_neg_integer()} | {error, parse_error}.

parse_information_unit(Value) when is_integer(Value), Value >= 0 ->
    {ok, Value};
parse_information_unit(Value) when is_binary(Value) ->
    parse_information_unit(unicode:characters_to_list(Value));
parse_information_unit(Value0) when is_list(Value0) ->
    Value = string:trim(Value0),
    case re:run(Value, "^([0-9]+)([a-zA-Z]*)$", [unicode, {capture, all_but_first, list}]) of
        {match, [Num, Unit]} ->
            case multiplier(string:lowercase(Unit)) of
                undefined ->
                    {error, parse_error};
                Multiplier ->
                    {ok, list_to_integer(Num) * Multiplier}
            end;
        nomatch ->
            {error, parse_error}
    end;
parse_information_unit(_) ->
    {error, parse_error}.

%% There is no industry standard on what K, M, G, T, P means (is G a gigabyte or a gibibyte?), so
%% starting with `3.13` we treat those the same way as Kubernetes does [1].
%%
%% 1. https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#meaning-of-memory
multiplier("") -> 1;
multiplier(U) when U =:= "k"; U =:= "kb" -> 1000;
multiplier(U) when U =:= "m"; U =:= "mb" -> 1000_000;
multiplier(U) when U =:= "g"; U =:= "gb" -> 1000_000_000;
multiplier(U) when U =:= "t"; U =:= "tb" -> 1000_000_000_000;
multiplier(U) when U =:= "p"; U =:= "pb" -> 1000_000_000_000_000;
multiplier(U) when U =:= "ki"; U =:= "kib" -> 1024;
multiplier(U) when U =:= "mi"; U =:= "mib" -> 1024 * 1024;
multiplier(U) when U =:= "gi"; U =:= "gib" -> 1024 * 1024 * 1024;
multiplier(U) when U =:= "ti"; U =:= "tib" -> 1024 * 1024 * 1024 * 1024;
multiplier(U) when U =:= "pi"; U =:= "pib" -> 1024 * 1024 * 1024 * 1024 * 1024;
multiplier(_) -> undefined.
