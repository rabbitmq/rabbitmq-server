%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_mqtt_retained_msg_store_noop).

-behaviour(rabbit_mqtt_retained_msg_store).

-export([new/2, recover/2, store_batch/2, lookup/2, purge/1, info/1, terminate/1,
         metrics_reader/1]).

new(_Dir, _VHost) ->
  ok.

recover(_Dir, _VHost) ->
  {ok, ok, #{}}.

store_batch(Writes, State) ->
  {State, [{Ref, ok} || #{ref := Ref} <- Writes]}.

lookup(_Topic, _State) ->
  undefined.

purge(_State) ->
  ok.

info(_State) ->
  #{count => 0, size_bytes => 0}.

terminate(_State) ->
  ok.

metrics_reader(State) ->
    {?MODULE, info, [State]}.
