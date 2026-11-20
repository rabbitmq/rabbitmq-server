%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

%% The session and the subscriptions of an MQTT connection.
-module(rabbit_mgmt_wm_connection_mqtt).

-export([init/2, to_json/2, content_types_provided/2, is_authorized/2]).
-export([resource_exists/2]).
-export([variances/2]).

-include_lib("rabbitmq_management_agent/include/rabbit_mgmt_records.hrl").
-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("kernel/include/logger.hrl").

-define(TIMEOUT, 10_000).

init(Req, _State) ->
    {cowboy_rest, rabbit_mgmt_headers:set_common_permission_headers(Req, ?MODULE), #context{}}.

variances(Req, Context) ->
    {[<<"accept-encoding">>, <<"origin">>], Req, Context}.

content_types_provided(ReqData, Context) ->
    {rabbit_mgmt_util:responder_map(to_json), ReqData, Context}.

resource_exists(ReqData, Context = #context{impl = Conn}) ->
    {Conn =/= not_found, ReqData, Context}.

to_json(ReqData, Context = #context{impl = Conn}) ->
    case proplists:get_value(protocol, Conn) of
        {'MQTT', _} ->
            reply(rabbit_mqtt_reader, Conn, ReqData, Context);
        {'Web MQTT', _} ->
            reply(rabbit_web_mqtt_handler, Conn, ReqData, Context);
        _ ->
            rabbit_mgmt_util:bad_request(<<"connection does not use MQTT">>,
                                         ReqData,
                                         Context)
    end.

is_authorized(ReqData, Context) ->
    rabbit_mgmt_util:is_authorized_user(ReqData, Context,
                                        fun() -> conn(ReqData) end).

%%--------------------------------------------------------------------

%% Connections on nodes older than `5.0.0' terminate when asked for `details'.
reply(Module, Conn, ReqData, Context) ->
    case rabbit_feature_flags:is_enabled('rabbitmq_5.0.0') of
        true ->
            reply_details(Module, Conn, ReqData, Context);
        false ->
            rabbit_mgmt_util:service_unavailable(
              <<"feature flag rabbitmq_5.0.0 is disabled">>, ReqData, Context)
    end.

%% The module is called on the connection's node, because it belongs to a
%% plugin that might not be enabled on this node.
reply_details(Module, Conn, ReqData, Context) ->
    Pid = proplists:get_value(pid, Conn),
    try erpc:call(node(Pid), Module, info, [Pid, [details]], ?TIMEOUT) of
        [{details, Details}] ->
            rabbit_mgmt_util:reply(Details, ReqData, Context)
    catch Class:Reason ->
              ?LOG_WARNING("Failed to get the details of MQTT connection ~p: ~tp:~tp",
                           [Pid, Class, Reason]),
              rabbit_mgmt_util:internal_server_error(
                <<"failed to get the details of the connection">>,
                ReqData, Context)
    end.

conn(Req) ->
    case rabbit_connection_tracking:lookup(rabbit_mgmt_util:id(connection, Req)) of
        #tracked_connection{name = Name,
                            pid = Pid,
                            protocol = Protocol,
                            username = Username} ->
            [{name, Name},
             {pid, Pid},
             {protocol, Protocol},
             {user, Username}];
        not_found ->
            not_found
    end.
