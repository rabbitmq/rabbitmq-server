%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_confirms).

-include("rabbit_mqtt_packet.hrl").
-compile({no_auto_import, [size/1]}).

-export([init/0,
         insert/3,
         confirm/3,
         reject/2,
         remove_queue/2,
         size/1,
         contains/2,
         awaiting/3]).

-type dependency() :: rabbit_amqqueue:name() | retained.
-type correlation() :: {packet_id(), reference()}.
-opaque state() :: #{packet_id() => {reference(), #{dependency() => ok}}}.
-export_type([state/0]).

-spec init() -> state().
init() ->
    maps:new().

-spec size(state()) -> non_neg_integer().
size(State) ->
    maps:size(State).

-spec contains(packet_id(), state()) -> boolean().
contains(PktId, State) ->
    maps:is_key(PktId, State).

-spec awaiting(correlation(), dependency(), state()) -> boolean().
awaiting({Id, Ref}, Dependency, State) ->
    case State of
        #{Id := {Ref, Dependencies}} -> is_map_key(Dependency, Dependencies);
        _ -> false
    end.

-spec insert(correlation(), [dependency()], state()) -> state().
insert({Id, Ref}, Dependencies, State) ->
    {Ref, Existing} = maps:get(Id, State, {Ref, #{}}),
    State#{Id => {Ref, maps:merge(Existing, maps:from_keys(Dependencies, ok))}}.

-spec confirm([correlation() | 0], dependency(), state()) -> {[packet_id()], state()}.
confirm(Correlations, Dependency, State) ->
    lists:foldl(fun(Corr, Acc) -> confirm_one(Corr, Dependency, Acc) end,
                {[], State}, Correlations).

-spec reject([correlation() | 0], state()) -> {[packet_id()], state()}.
reject(Correlations, State) ->
    lists:foldl(fun({Id, Ref}, {Ids, S} = Acc) ->
                        case S of
                            #{Id := {Ref, _}} -> {[Id | Ids], maps:remove(Id, S)};
                            _ -> Acc
                        end;
                   (_, Acc) -> Acc
                end, {[], State}, Correlations).

-spec remove_queue(rabbit_amqqueue:name(), state()) -> {[packet_id()], state()}.
remove_queue(QName, State) ->
    Correlations = [{Id, Ref} || Id := {Ref, Dependencies} <- State,
                                 is_map_key(QName, Dependencies)],
    confirm(Correlations, QName, State).

confirm_one({Id, Ref}, Dependency, {Ids, State} = Acc) ->
    case State of
        #{Id := {Ref, Dependencies}} when is_map_key(Dependency, Dependencies) ->
            case map_size(Dependencies) of
                1 -> {[Id | Ids], maps:remove(Id, State)};
                _ -> {Ids, State#{Id := {Ref, maps:remove(Dependency, Dependencies)}}}
            end;
        _ -> Acc
    end;
confirm_one(0, _, Acc) -> Acc.
