%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(rabbit_mqtt_retained_msg_store_test).
-behaviour(rabbit_mqtt_retained_msg_store).

-include("rabbit_mqtt_packet.hrl").

-export([metrics_reader/1, new/2, recover/2, insert/3, lookup/2, match/4, delete/2, purge/1, info/1, terminate/1, gate/1, store_batch/2, handle_event/2]).

metrics_reader(State) -> {?MODULE, info, [State]}.

new(_Dir, VHost) ->
    Tab = rabbit_mqtt_util:vhost_name_to_table_name(VHost),
    ets:new(Tab, [named_table, ordered_set, public]).

recover(_Dir, _VHost) -> {error, uninitialized}.

insert(Topic, Msg, State) ->
    Tab = table(State),
    true = ets:insert(Tab, {Topic, Msg}),
    ok.

purge(State) ->
    true = ets:delete_all_objects(table(State)),
    ok.

lookup(Topic, State) ->
    Tab = table(State),
    case ets:lookup(Tab, Topic) of
        [] -> undefined;
        [{_, Msg}] -> Msg
    end.

match(Filter, #{limit := Limit}, Cursor, State) ->
    Tab = table(State),
    Control = application:get_env(rabbitmq_mqtt, retained_store_test_control, #{}),
    case Cursor =:= start andalso maps:get(gate_first, Control, false) of
        true ->
            #{tag := Tag, gate := Gate} = Control,
            notify(Control, {page, Cursor, Gate}),
            Gate ! {Tag, await, self()},
            receive {Tag, continue} -> ok after 10000 -> error(page_timeout) end;
        false -> notify(Control, {page, Cursor, self()})
    end,
    PageSize = min(Limit, maps:get(page_size, Control, Limit)),
    Key = case Cursor of
              start -> ets:first(Tab);
              {continue, Last} -> ets:next(Tab, Last)
          end,
    page(Key, Filter, PageSize, Tab, [], Cursor).

page('$end_of_table', _Filter, _Limit, _Tab, Acc, _Cursor) ->
    {ok, lists:reverse(Acc), done};
page(_Key, _Filter, 0, _Tab, Acc, Cursor) ->
    {ok, lists:reverse(Acc), Cursor};
page(Key, Filter, Limit, Tab, Acc, _Cursor) ->
    Next = ets:next(Tab, Key),
    case ets:lookup(Tab, Key) of
        [{Topic, Msg}] ->
            case matches(binary:split(Filter, <<"/">>, [global]),
                         binary:split(Topic, <<"/">>, [global])) of
                true -> page(Next, Filter, Limit - 1, Tab, [{Topic, Msg} | Acc], {continue, Key});
                false -> page(Next, Filter, Limit, Tab, Acc, {continue, Key})
            end;
        [] -> page(Next, Filter, Limit, Tab, Acc, {continue, Key})
    end.

matches([<<C>> | _], [<<"$", _/binary>> | _]) when C =:= $#; C =:= $+ -> false;
matches(Filter, Topic) -> matches_levels(Filter, Topic).

matches_levels([<<"#">>], _) -> true;
matches_levels([<<"+">> | Filter], [_ | Topic]) -> matches_levels(Filter, Topic);
matches_levels([Level | Filter], [Level | Topic]) -> matches_levels(Filter, Topic);
matches_levels([], []) -> true;
matches_levels(_, _) -> false.

delete(Topic, State) ->
    Tab = table(State),
    true = ets:delete(Tab, Topic),
    ok.

info(State) ->
    Tab = table(State),
    Bytes = ets:foldl(fun({_, Msg}, Acc) ->
                             {Metadata, Payload} = mc_mqtt:size(Msg),
                             Acc + Metadata + Payload
                     end, 0, Tab),
    #{count => ets:info(Tab, size), size_bytes => Bytes}.

terminate(_Tab) -> ok.

notify(#{observer := Pid, tag := Tag}, Event) -> Pid ! {Tag, Event}, ok;
notify(_, _) -> ok.

gate(Tag) ->
    receive
        {Tag, await, Owner} ->
            receive {Tag, continue} -> ok after 5000 -> ok end,
            Owner ! {Tag, continue}
    after 10000 -> ok
    end.

table(#{table := Tab}) -> Tab;
table(Tab) -> Tab.

store_batch(Writes, State0) ->
    Control = application:get_env(rabbitmq_mqtt, retained_store_test_control, #{}),
    case maps:get(writes, Control, immediate) of
        immediate ->
            lists:foreach(fun(W) -> apply_write(W, State0) end, Writes),
            {State0, [{maps:get(ref, W), ok} || W <- Writes]};
        Mode ->
            State = case State0 of
                        #{pending := _} -> State0;
                        _ -> #{table => State0, pending => #{}}
                    end,
            notify(Control, {writes, self(), Writes}),
            Pending = lists:foldl(fun(W, P) -> P#{maps:get(ref, W) => W} end,
                                  maps:get(pending, State), Writes),
            case Mode of
                pending -> ok;
                {delay, Ms} -> erlang:send_after(Ms, self(), {?MODULE, complete, [{maps:get(ref, W), ok} || W <- Writes]})
            end,
            {State#{pending => Pending}, [{maps:get(ref, W), pending} || W <- Writes]}
    end.

handle_event({?MODULE, complete, Results}, State = #{pending := Pending0}) ->
    {Pending, Completed} = lists:foldl(fun({Ref, Result}, {P, Acc}) ->
        case maps:find(Ref, P) of
            error -> {P, Acc};
            {ok, W} ->
                case Result of ok -> apply_write(W, State); _ -> ok end,
                P1 = case Result of {uncertain, _} -> P; _ -> maps:remove(Ref, P) end,
                {P1, [{Ref, Result} | Acc]}
        end
    end, {Pending0, []}, Results),
    {State#{pending => Pending}, lists:reverse(Completed)};
handle_event(_, _) -> unhandled.

apply_write(#{topic := Topic, message := undefined}, State) -> delete(Topic, State);
apply_write(#{topic := Topic, message := Msg}, State) -> insert(Topic, Msg, State).
