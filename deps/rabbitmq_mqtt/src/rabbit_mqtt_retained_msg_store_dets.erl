%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_retained_msg_store_dets).

-behaviour(rabbit_mqtt_retained_msg_store).

-include("rabbit_mqtt.hrl").
-include("rabbit_mqtt_packet.hrl").
-include_lib("kernel/include/logger.hrl").

-export([new/2, recover/2, store_batch/2, lookup/2, purge/1, info/1, terminate/1,
         metrics_reader/1]).

-record(store_state, {table :: dets:tab_name()}).

-type store_state() :: #store_state{}.

-spec new(file:name_all(), rabbit_types:vhost()) -> store_state().
new(Dir, VHost) ->
    {ok, TabName} = open_table(Dir, VHost),
    #store_state{table = TabName}.

-spec recover(file:name_all(), rabbit_types:vhost()) ->
    {ok, store_state(), rabbit_mqtt_retained_msg_store:expire()} |
    {error, uninitialized}.
recover(Dir, VHost) ->
    case open_table(Dir, VHost) of
        {ok, TabName}  ->
            {ok,
             #store_state{table = TabName},
             rabbit_mqtt_retained_msg_store:expire(dets, TabName)};
        {error, Reason} ->
            ?LOG_ERROR("~s failed to open table: ~p", [?MODULE, Reason]),
            {error, uninitialized}
    end.

-spec lookup(topic(), store_state()) ->
    mqtt_msg() | mqtt_msg_v0() | undefined.
lookup(Topic, #store_state{table = T}) ->
  case dets:lookup(T, Topic) of
    []      -> undefined;
    [#retained_message{mqtt_msg = Msg}] -> Msg
  end.

-spec store_batch([rabbit_mqtt_retained_msg_store:write()], store_state()) ->
    {store_state(), [rabbit_mqtt_retained_msg_store:write_completion()]}.
store_batch(Writes, State = #store_state{table = T}) ->
    Results = [begin
                   Result = case Msg of
                                undefined -> dets:delete(T, Topic);
                                _ -> dets:insert(T, #retained_message{topic = Topic, mqtt_msg = Msg})
                            end,
                   {Ref, Confirm, Result}
               end || #{ref := Ref, topic := Topic, message := Msg, confirm := Confirm} <- Writes],
    Sync = case lists:any(fun({_, Confirm, Result}) -> Confirm andalso Result =:= ok end, Results) of
               true -> dets:sync(T);
               false -> ok
           end,
    {State, [{Ref, case Confirm andalso Result =:= ok of true -> Sync; false -> Result end}
             || {Ref, Confirm, Result} <- Results]}.

-spec purge(store_state()) -> ok | {error, term()}.
purge(#store_state{table = T}) ->
  case dets:delete_all_objects(T) of
    ok -> dets:sync(T);
    {error, _} = Error -> Error
  end.

-spec info(store_state()) -> rabbit_mqtt_retained_msg_store:store_info().
info(#store_state{table = T}) ->
  %% `dets:info/1` returns both items, `dets:info/2` would take two calls.
  Info = dets:info(T),
  #{count => proplists:get_value(size, Info),
    size_bytes => proplists:get_value(file_size, Info)}.

-spec terminate(store_state()) -> ok.
terminate(#store_state{table = T}) ->
  ok = dets:close(T).

open_table(Dir, VHost) ->
    Tab = rabbit_mqtt_util:vhost_name_to_table_name(VHost),
    Path = rabbit_mqtt_util:path_for(Dir, VHost, ".dets"),
    AutoSave = rabbit_misc:get_env(?APP_NAME, retained_message_store_dets_sync_interval, 2000),
    dets:open_file(Tab, [{type, set},
                         {keypos, #retained_message.topic},
                         {file, Path},
                         {ram_file, false},
                         {repair, true},
                         {auto_save, AutoSave}]).

metrics_reader(State) ->
    {?MODULE, info, [State]}.
