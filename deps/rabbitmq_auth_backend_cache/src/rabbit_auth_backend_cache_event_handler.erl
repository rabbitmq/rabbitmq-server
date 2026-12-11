%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(rabbit_auth_backend_cache_event_handler).

-behaviour(gen_event).

-export([init/1, handle_call/2, handle_event/2, handle_info/2,
         terminate/2, code_change/3]).

-include_lib("rabbit_common/include/rabbit.hrl").

-define(CLEAR_TIMEOUT, 5000).

-rabbit_boot_step({?MODULE,
                   [{description, "auth backend cache event handler"},
                    {mfa,         {gen_event, add_handler,
                                   [rabbit_event, ?MODULE, []]}},
                    {cleanup,     {gen_event, delete_handler,
                                   [rabbit_event, ?MODULE, []]}},
                    {requires,    [rabbit_connection_tracking_handler]}]}).

init([]) ->
    {ok, []}.

handle_event(#event{type = user_deleted}, State) ->
    clear_cache("user deletion"),
    {ok, State};
handle_event(#event{type = Type}, State)
  when Type =:= permission_created;
       Type =:= permission_deleted;
       Type =:= topic_permission_created;
       Type =:= topic_permission_deleted ->
    clear_cache("permission change"),
    {ok, State};
handle_event(_Event, State) ->
    {ok, State}.

handle_call(_Request, State) ->
    {ok, not_understood, State}.

handle_info(_Info, State) ->
    {ok, State}.

terminate(_Arg, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

-spec clear_cache(string()) -> ok.
clear_cache(Reason) ->
    _ = rabbit_misc:append_rpc_all_nodes(
          rabbit_nodes:list_running(), rabbit_auth_backend_cache,
          clear_cache, [Reason], ?CLEAR_TIMEOUT),
    ok.
